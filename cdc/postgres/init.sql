-- Base relationnelle de l'opérateur SmartBike (schéma « referentiel »).
-- Exécuté automatiquement au PREMIER démarrage du conteneur PostgreSQL.
-- Chaque modification de ces tables est capturée par Debezium (CDC) et envoyée dans Kafka.

CREATE SCHEMA IF NOT EXISTS referentiel;

-- 1. Référentiel des stations (source : flux GBFS station_information de Citi Bike)
CREATE TABLE referentiel.stations (
    station_id   TEXT PRIMARY KEY,              -- identifiant du flux temps réel (ex. 66dc292c-…)
    short_name   TEXT,                          -- identifiant utilisé dans les trajets (ex. 6560.01)
    name         TEXT NOT NULL,
    capacity     INTEGER NOT NULL CHECK (capacity >= 0),   -- nombre total de places
    lat          DOUBLE PRECISION,
    lon          DOUBLE PRECISION,
    region       TEXT,                          -- NYC District, JC District, Hoboken District
    zone         TEXT,                          -- zone d'environ 1 km (position généralisée)
    is_active    BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ON referentiel.stations (short_name);

-- 2. Tickets de maintenance (synthétiques)
CREATE TABLE referentiel.maintenance_tickets (
    ticket_id    SERIAL PRIMARY KEY,
    station_id   TEXT NOT NULL REFERENCES referentiel.stations (station_id),
    kind         TEXT NOT NULL,                 -- borne cassée, nettoyage, écran…
    status       TEXT NOT NULL CHECK (status IN ('ouvert', 'en_cours', 'ferme')),
    opened_at    TIMESTAMPTZ NOT NULL,
    closed_at    TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 3. Abonnés (SYNTHÉTIQUES, générés avec Faker) : seules données « personnelles » du projet,
--    utilisées pour démontrer les mesures RGPD (pseudonymisation, minimisation, effacement).
CREATE TABLE referentiel.subscribers (
    subscriber_id     UUID PRIMARY KEY,
    first_name        TEXT NOT NULL,
    last_name         TEXT NOT NULL,
    email             TEXT NOT NULL UNIQUE,
    phone             TEXT,
    birth_year        INTEGER,
    home_lat          DOUBLE PRECISION,         -- position précise : sera généralisée en zone
    home_lon          DOUBLE PRECISION,
    plan              TEXT NOT NULL,            -- annuel, mensuel, pass_jour
    consent_marketing BOOLEAN NOT NULL DEFAULT FALSE,
    signup_date       DATE NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- REPLICA IDENTITY FULL : pour une mise à jour ou une suppression, Debezium envoie aussi
-- l'ANCIENNE version complète de la ligne (« before »), utile pour l'historique et l'audit.
ALTER TABLE referentiel.stations            REPLICA IDENTITY FULL;
ALTER TABLE referentiel.maintenance_tickets REPLICA IDENTITY FULL;
ALTER TABLE referentiel.subscribers         REPLICA IDENTITY FULL;

-- Mise à jour automatique de updated_at à chaque modification
CREATE OR REPLACE FUNCTION referentiel.touch_updated_at() RETURNS trigger AS $$
BEGIN NEW.updated_at := now(); RETURN NEW; END; $$ LANGUAGE plpgsql;

CREATE TRIGGER stations_touch    BEFORE UPDATE ON referentiel.stations
    FOR EACH ROW EXECUTE FUNCTION referentiel.touch_updated_at();
CREATE TRIGGER tickets_touch     BEFORE UPDATE ON referentiel.maintenance_tickets
    FOR EACH ROW EXECUTE FUNCTION referentiel.touch_updated_at();
CREATE TRIGGER subscribers_touch BEFORE UPDATE ON referentiel.subscribers
    FOR EACH ROW EXECUTE FUNCTION referentiel.touch_updated_at();
