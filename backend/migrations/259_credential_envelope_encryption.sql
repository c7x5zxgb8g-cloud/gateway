-- Widen proxies.password from VARCHAR(100) to TEXT to accommodate enc:v1:... envelope ciphertexts.
ALTER TABLE proxies ALTER COLUMN password TYPE TEXT;
