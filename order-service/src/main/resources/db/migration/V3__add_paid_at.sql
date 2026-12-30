ALTER TABLE orders ADD COLUMN paid_at TIMESTAMPTZ;

-- The database records the payment time itself
CREATE FUNCTION set_paid_at() RETURNS trigger AS $$
BEGIN
    IF NEW.status = 'PAID' AND OLD.status <> 'PAID' THEN
        NEW.paid_at = now();
    END IF;
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER orders_paid_at BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION set_paid_at();
