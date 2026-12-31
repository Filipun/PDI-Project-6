// Consistency checks (expected 0) after ingestion or a rebuild.
// (Aggregate first, then add the label; see duplicates.cypher.)

// facts without provenance
OPTIONAL MATCH (f:Fact) WHERE NOT ()-[:ASSERTS]->(f)
WITH count(f) AS n RETURN 'facts_without_provenance' AS check, n;

// facts whose subject/object structure is broken
OPTIONAL MATCH (f:Fact) WHERE NOT (f)-[:SUBJECT]->(:Entity) OR NOT (f)-[:OBJECT]->(:Entity)
WITH count(f) AS n RETURN 'facts_missing_endpoints' AS check, n;

// fact without the matching direct edge
OPTIONAL MATCH (f:Fact)-[:SUBJECT]->(s:Entity), (f)-[:OBJECT]->(o:Entity)
WHERE NOT EXISTS { MATCH (s)-[r]->(o) WHERE type(r) = f.relation }
WITH count(f) AS n RETURN 'facts_missing_direct_edge' AS check, n;

// entities not used by any fact
OPTIONAL MATCH (e:Entity) WHERE NOT ()-[:SUBJECT|OBJECT]->(e)
WITH count(e) AS n RETURN 'orphan_entities' AS check, n;

// assertions per validator version (after a rules change + replay)
MATCH ()-[a:ASSERTS]->() WITH a.validator_version AS v, count(*) AS n
RETURN 'assertions_by_validator_version' AS check, v, n ORDER BY v;
