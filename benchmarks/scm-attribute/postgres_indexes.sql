CREATE UNIQUE INDEX IF NOT EXISTS item_member_item_code_idx
    ON srotara_scm.item_member (item_code) INCLUDE (item_id);
CREATE INDEX IF NOT EXISTS item_member_class_code_idx
    ON srotara_scm.item_member (class_code, item_id);
CREATE INDEX IF NOT EXISTS item_member_assortment_rank_idx
    ON srotara_scm.item_member (assortment_rank, item_id);

ANALYZE srotara_scm.time_member;
ANALYZE srotara_scm.item_member;
