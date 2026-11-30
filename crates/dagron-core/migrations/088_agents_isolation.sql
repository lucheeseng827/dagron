-- Mirrors migrations_pg/116_agents_isolation.sql: an agent's isolation floor.
ALTER TABLE agents ADD COLUMN isolation TEXT;
