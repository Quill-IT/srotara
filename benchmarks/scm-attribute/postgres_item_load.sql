INSERT INTO srotara_scm.item_member (
    item_id,
    item_code,
    class_code,
    assortment_rank
)
SELECT
    item_id,
    'ITEM-' || lpad(item_id::text, 10, '0'),
    'CLASS-' || lpad(((item_id - 1) % 10000)::text, 5, '0'),
    item_id
FROM generate_series(1, %s) AS items(item_id);
