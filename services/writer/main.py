"""Graph writer: facts -> Neo4j.

Graph model (see neo4j/schema.cypher):

    (:Report)-[:HAS_CHUNK]->(:Chunk)-[:ASSERTS {provenance}]->(:Fact)
    (:Fact)-[:SUBJECT]->(:Entity:<Type>)   (:Fact)-[:OBJECT]->(:Entity:<Type>)
    (:Entity)-[:<RELATION>]->(:Entity)     direct edge for convenient querying

The Fact node reifies the triple so that provenance (possibly from many
chunks) can be attached to it. IDEMPOTENT_WRITES=false switches MERGE to a
naive CREATE (baseline for the Duplicates experiment).
"""
from __future__ import annotations

from pathlib import Path

from neo4j import GraphDatabase
from neo4j.exceptions import ConstraintError

from common import config
from common.faults import maybe_crash
from common.kafka_io import make_consumer, make_producer, run_loop
from common.logging_setup import setup
from common.messages import FactMsg, RejectedMsg, decode, encode

log = setup("writer")

ALLOWED_LABELS = {"ThreatActor", "Malware", "Tool", "Vulnerability", "Technique", "Campaign"}
ALLOWED_RELATIONS = {"USES", "EXPLOITS", "ATTRIBUTED_TO", "ALIAS_OF"}

MERGE_FACT = """
MERGE (r:Report {report_id: $p.report_id})
  ON CREATE SET r.report_hash = $p.report_hash, r.source_url = $p.source_url
MERGE (c:Chunk {chunk_key: $chunk_key})
  ON CREATE SET c.report_id = $p.report_id, c.chunk_id = $p.chunk_id
MERGE (r)-[:HAS_CHUNK]->(c)
MERGE (s:Entity {key: $s.key})
  ON CREATE SET s.name = $s.name, s.type = $s.type, s.attack_id = $s.attack_id
SET s:{s_label}
MERGE (o:Entity {key: $o.key})
  ON CREATE SET o.name = $o.name, o.type = $o.type, o.attack_id = $o.attack_id
SET o:{o_label}
MERGE (f:Fact {fact_id: $fact_id})
  ON CREATE SET f.relation = $relation, f.created_at = datetime()
MERGE (f)-[:SUBJECT]->(s)
MERGE (f)-[:OBJECT]->(o)
MERGE (s)-[:{relation}]->(o)
// one assertion per (chunk, fact, extraction, rules version): a replay with new
// validator rules adds new assertions instead of silently reusing the old ones
MERGE (c)-[a:ASSERTS {extraction_key: $p.extraction_key, validator_version: $p.validator_version}]->(f)
  ON CREATE SET a.model = $p.model, a.prompt_version = $p.prompt_version,
                a.confidence = $p.confidence, a.evidence = $p.evidence,
                a.raw_subject = $s.raw_name, a.raw_object = $o.raw_name,
                a.created_at = datetime()
"""

# naive baseline: every delivery creates new nodes and edges
CREATE_FACT = """
MERGE (r:Report {report_id: $p.report_id})
  ON CREATE SET r.report_hash = $p.report_hash, r.source_url = $p.source_url
MERGE (c:Chunk {chunk_key: $chunk_key})
  ON CREATE SET c.report_id = $p.report_id, c.chunk_id = $p.chunk_id
MERGE (r)-[:HAS_CHUNK]->(c)
CREATE (s:Entity:{s_label} {key: $s.key, name: $s.name, type: $s.type, attack_id: $s.attack_id})
CREATE (o:Entity:{o_label} {key: $o.key, name: $o.name, type: $o.type, attack_id: $o.attack_id})
CREATE (f:Fact {fact_id: $fact_id, relation: $relation, created_at: datetime()})
CREATE (f)-[:SUBJECT]->(s), (f)-[:OBJECT]->(o), (s)-[:{relation}]->(o)
CREATE (c)-[:ASSERTS {extraction_key: $p.extraction_key, model: $p.model, prompt_version: $p.prompt_version,
                      confidence: $p.confidence, evidence: $p.evidence, validator_version: $p.validator_version,
                      raw_subject: $s.raw_name, raw_object: $o.raw_name, created_at: datetime()}]->(f)
"""


def apply_schema(driver) -> None:
    statements = [s.strip() for s in Path(__file__).with_name("schema.cypher").read_text().split(";")]
    with driver.session() as session:
        for stmt in statements:
            body = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("//")).strip()
            if body:
                session.run(body).consume()
    log.info("schema applied")


def query_for(fact: FactMsg) -> str:
    # labels and relationship types cannot be query parameters; they are checked against a whitelist
    assert fact.subject.type in ALLOWED_LABELS and fact.object.type in ALLOWED_LABELS
    assert fact.relation in ALLOWED_RELATIONS
    template = MERGE_FACT if config.IDEMPOTENT_WRITES else CREATE_FACT
    return (template.replace("{s_label}", fact.subject.type)
                    .replace("{o_label}", fact.object.type)
                    .replace("{relation}", fact.relation))


def main() -> None:
    driver = GraphDatabase.driver(config.NEO4J_URI, auth=(config.NEO4J_USER, config.NEO4J_PASSWORD))
    driver.verify_connectivity()
    if config.NEO4J_CONSTRAINTS:
        apply_schema(driver)
    consumer = make_consumer("writers", [config.TOPIC_FACTS])
    producer = make_producer("writer")
    log.info("idempotent=%s constraints=%s", config.IDEMPOTENT_WRITES, config.NEO4J_CONSTRAINTS)

    def handle(msg) -> None:
        fact = decode(FactMsg, msg.value())
        params = {
            "fact_id": fact.fact_id, "relation": fact.relation,
            "s": fact.subject.model_dump(), "o": fact.object.model_dump(),
            "p": fact.provenance.model_dump(),
            "chunk_key": f"{fact.provenance.report_id}:{fact.provenance.chunk_id}",
        }
        query = query_for(fact)
        for attempt in range(3):
            try:
                with driver.session() as session:
                    session.execute_write(lambda tx: tx.run(query, **params).consume())
                break
            except ConstraintError as e:
                # two concurrent MERGEs of the same new node: the loser retries and finds the node.
                # Still failing (only with IDEMPOTENT_WRITES=false: CREATE of an existing key):
                # the fact goes to the DLQ instead of blocking the partition forever.
                if attempt == 2:
                    p = fact.provenance
                    log.warning("constraint violation, fact %s to DLQ: %s", fact.fact_id, e.message)
                    producer.produce(config.TOPIC_DLQ, key=params["chunk_key"].encode(), value=encode(RejectedMsg(
                        stage="writer", reason="constraint_violation", detail=str(e.message)[:300],
                        report_id=p.report_id, chunk_id=p.chunk_id, extraction_key=p.extraction_key,
                        model=p.model, prompt_version=p.prompt_version, validator_version=p.validator_version,
                        payload=fact.model_dump_json())))
        maybe_crash("after_write")    # written, offset not committed -> redelivery

    try:
        run_loop(consumer, handle, producer)
    finally:
        driver.close()


if __name__ == "__main__":
    main()
