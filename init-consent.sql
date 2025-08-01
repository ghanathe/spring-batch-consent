CREATE TABLE data_sharing_consent (
    customer_id BIGINT PRIMARY KEY,
    create_date DATETIME NOT NULL
);

-- Insert sample data (6 records for testing)
INSERT INTO data_sharing_consent (customer_id, create_date)
SELECT n, NOW() - INTERVAL n DAY
FROM (SELECT a.N + 1 AS n
      FROM (SELECT 0 AS N UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5) a
      ORDER BY n LIMIT 6) t;