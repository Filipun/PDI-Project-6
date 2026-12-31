// Graph statistics (required result 1).

MATCH (e:Entity) RETURN 'nodes' AS kind, e.type AS type, count(*) AS n ORDER BY n DESC;

MATCH (:Entity)-[r]->(:Entity) RETURN 'edges' AS kind, type(r) AS type, count(*) AS n ORDER BY n DESC;

MATCH (r:Report)-[:HAS_CHUNK]->(:Chunk)-[:ASSERTS]->(f:Fact)
WITH r, count(DISTINCT f) AS facts
WITH avg(facts) AS mean, stDev(facts) AS sd, min(facts) AS min, max(facts) AS max
RETURN 'facts_per_report' AS kind, mean, sd, min, max;
