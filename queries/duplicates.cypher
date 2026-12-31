// Duplicate checks. Each statement returns one row; all counts should be 0
// with all idempotency mechanisms enabled.
// (Aggregate first, add the label afterwards: a literal next to an aggregate is a
//  grouping key, and the statement would return no row at all when nothing matches.)

// entity nodes sharing a key
OPTIONAL MATCH (n:Entity) WITH n.key AS key, count(n) AS c WHERE c > 1
WITH count(key) AS keys, coalesce(sum(c - 1), 0) AS extra
RETURN 'duplicate_entities' AS check, keys, extra;

// fact nodes sharing a fact_id
OPTIONAL MATCH (f:Fact) WITH f.fact_id AS id, count(f) AS c WHERE c > 1
WITH count(id) AS keys, coalesce(sum(c - 1), 0) AS extra
RETURN 'duplicate_facts' AS check, keys, extra;

// parallel direct edges of the same type between the same entities (by key)
OPTIONAL MATCH (s:Entity)-[r]->(o:Entity)
WITH s.key AS s, type(r) AS t, o.key AS o, count(r) AS c WHERE c > 1
WITH count(*) AS keys, coalesce(sum(c - 1), 0) AS extra
RETURN 'duplicate_edges' AS check, keys, extra;

// the same extraction asserted the same fact more than once (under the same rules version)
OPTIONAL MATCH (ch:Chunk)-[a:ASSERTS]->(f:Fact)
WITH ch.chunk_key AS chunk, f.fact_id AS fact, a.extraction_key AS ek, a.validator_version AS v, count(a) AS n WHERE n > 1
WITH count(*) AS keys, coalesce(sum(n - 1), 0) AS extra
RETURN 'duplicate_assertions' AS check, keys, extra;

// one chunk extracted under several extraction keys (other model or prompt version);
// expected after switching LLM_MODEL or PROMPT_VERSION, otherwise 0.
// (Repeated calls of the same model share the key: their divergence is measured
//  from the candidate-facts topic by experiments/duplicates.py.)
OPTIONAL MATCH (ch:Chunk)-[a:ASSERTS]->(:Fact)
WITH ch, count(DISTINCT a.extraction_key) AS runs WHERE runs > 1
WITH count(ch) AS keys
RETURN 'chunks_with_multiple_runs' AS check, keys, 0 AS extra;
