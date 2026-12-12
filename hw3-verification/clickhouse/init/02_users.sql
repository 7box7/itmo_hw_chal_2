CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY '2165ddae082fe5c14cbb411cebf5c5471ee041d3a06da0e3e4e151a25cd2bcb2';

GRANT SELECT ON lab.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_quota
KEYED BY user_name FOR INTERVAL 1 HOUR MAX queries = 100 TO analyst_ro;

