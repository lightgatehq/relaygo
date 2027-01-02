-- The builds marker is bound to the cursor write it was made with (RULE.md
-- amendment (a)): bound_generation holds the xmin of the cursor's own row,
-- read in the transaction that wrote the cursor. Any later write of that row
-- by any image (an image before enforcement included) gives the row a new
-- xmin, and a logical restore rewrites every row, so the marker no longer
-- matches and the stored builds are not trusted as they are.
ALTER TABLE cursors ADD COLUMN IF NOT EXISTS bound_generation TEXT;
