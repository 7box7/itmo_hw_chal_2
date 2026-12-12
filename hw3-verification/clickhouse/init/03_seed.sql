INSERT INTO lab.events (event_time, event_type, user_id, country, amount)
WITH
    rand(number) % 100 AS event_weight,
    multiIf(event_weight < 49, 'view', event_weight < 75, 'click',
            event_weight < 88, 'add_to_cart', event_weight < 98, 'purchase', 'refund') AS kind,
    1 + (rand(number + 3) % 100000) AS amount_draw
SELECT
    toDateTime('2026-09-01 00:00:00', 'UTC') + toIntervalSecond(rand(number + 1) % (91 * 86400)),
    kind,
    1 + rand(number + 2) % 100000,
    ['RU', 'DE', 'KZ', 'GB', 'US'][1 + rand(number + 4) % 5],
    toDecimal64(if(kind IN ('view', 'click'), 0, toInt64(500 + intDiv(amount_draw * amount_draw, 100000))), 2) / 100
FROM numbers(10000000)
WHERE (SELECT count() FROM lab.events) = 0;

