-- Exécuté une seule fois, à la création du volume PostgreSQL.
CREATE DATABASE iceberg_catalog;
CREATE DATABASE airflow;

-- Amorçage du catalogue Iceberg JDBC (schéma V0, celui qu'Iceberg 1.6 crée lui-même).
\connect iceberg_catalog

CREATE TABLE IF NOT EXISTS iceberg_tables (
  catalog_name               VARCHAR(255) NOT NULL,
  table_namespace            VARCHAR(255) NOT NULL,
  table_name                 VARCHAR(255) NOT NULL,
  metadata_location          VARCHAR(1000),
  previous_metadata_location VARCHAR(1000),
  PRIMARY KEY (catalog_name, table_namespace, table_name)
);

CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
  catalog_name   VARCHAR(255) NOT NULL,
  namespace      VARCHAR(255) NOT NULL,
  property_key   VARCHAR(255) NOT NULL,
  property_value VARCHAR(1000),
  PRIMARY KEY (catalog_name, namespace, property_key)
);

-- Le catalogue par défaut est « lake » : Spark exige que lake.default existe à chaque session.
INSERT INTO iceberg_namespace_properties (catalog_name, namespace, property_key, property_value)
VALUES ('lake', 'default', 'exists', 'true')
ON CONFLICT DO NOTHING;
