-- Restore the validated pre-WeChat, pre-Zalo constraint. The ZBS migrations
-- roll back before upstream, but guard both origins so a mismatched migration
-- ledger fails closed before replacing the live constraint.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM issue WHERE origin_type IN ('weixin_chat', 'zalo_chat') LIMIT 1) THEN
        RAISE EXCEPTION 'cannot roll back WeChat issue origin while WeChat or Zalo issues remain';
    END IF;
END;
$$;
ALTER TABLE issue DROP CONSTRAINT IF EXISTS issue_origin_type_check;
ALTER TABLE issue ADD CONSTRAINT issue_origin_type_check
    CHECK (origin_type IN ('autopilot', 'quick_create', 'lark_chat', 'slack_chat', 'agent_create', 'dingtalk_chat', 'wecom_chat', 'telegram_chat', 'external_chat'))
    NOT VALID;
ALTER TABLE issue VALIDATE CONSTRAINT issue_origin_type_check;
