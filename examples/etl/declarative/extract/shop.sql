-- The shop's orders: two days of them, as an application writes them. The
-- extract takes one day (`updated_at` in its window); the clean step then
-- deals with what the application lets through: mixed-case and padded emails,
-- the test account's orders, a row written twice by a retried request, and an
-- order not yet priced.
DROP TABLE IF EXISTS orders;
CREATE TABLE orders (
    id             bigint,
    customer_email text,
    amount         numeric(10, 2),
    status         text,
    updated_at     timestamptz
);
INSERT INTO orders VALUES
    (1001, ' Ada@Example.com ', 490.30, 'paid',    '2026-11-17 09:30:00+00'),
    (1002, 'bob@example.com',    12.00, 'paid',    '2026-11-17 10:00:00+00'),
    (1002, 'bob@example.com',    12.00, 'paid',    '2026-11-17 10:00:00+00'),
    (1003, 'qa@test.example',     1.00, 'test',    '2026-11-17 11:00:00+00'),
    (1004, 'Carol@Example.com',   NULL, 'pending', '2026-11-17 23:59:59+00'),
    (1005, 'dan@example.com',    77.10, 'paid',    '2026-11-18 00:00:01+00');
