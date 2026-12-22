-- Guests: visitors trying a public demo (ADR 16). A guest is a member with
-- no password and an end date; some time after it, the user and everything
-- they own is deleted.
ALTER TABLE users ALTER COLUMN password_hash DROP NOT NULL;
ALTER TABLE users ADD COLUMN expires_at timestamptz;
ALTER TABLE users
    ADD CONSTRAINT users_password_or_expiry_check CHECK (password_hash IS NOT NULL OR expires_at IS NOT NULL),
    ADD CONSTRAINT users_guests_are_members_check CHECK (expires_at IS NULL OR role = 'member');

-- Counting live guests, and finding the expired ones.
CREATE INDEX users_expires_idx ON users (expires_at) WHERE expires_at IS NOT NULL;
