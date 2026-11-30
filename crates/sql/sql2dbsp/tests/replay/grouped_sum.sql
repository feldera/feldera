CREATE TABLE readings (station INTEGER NOT NULL, value BIGINT NOT NULL);
CREATE VIEW totals AS SELECT station, SUM(value) AS total FROM readings GROUP BY station;
