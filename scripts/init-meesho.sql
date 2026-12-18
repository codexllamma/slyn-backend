CREATE TABLE IF NOT EXISTS inventory (
    sku TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    variation TEXT NOT NULL,
    stock INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO inventory (sku, name, variation, stock) VALUES
    ('WHITE-CORDUROY-S', 'White Corduroy Shirt', 'S', 10),
    ('WHITE-CORDUROY-M', 'White Corduroy Shirt', 'M', 8),
    ('BLACK-LINEN-L',    'Black Linen Shirt',    'L', 15),
    ('DENIM-JACKET-M',   'Denim Trucker Jacket', 'M', 6),
    ('CHINO-BEIGE-32',   'Slim Chino Trouser',   '32', 20)
ON CONFLICT (sku) DO NOTHING;
