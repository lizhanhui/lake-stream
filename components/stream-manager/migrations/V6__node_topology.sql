-- Add availability zone and placement group topology columns to node registry
-- for cross-AZ and cross-placement-group replica spreading.
ALTER TABLE node
    ADD COLUMN availability_zone VARCHAR(128) NOT NULL DEFAULT '',
    ADD COLUMN placement_group   VARCHAR(128) NOT NULL DEFAULT '';
