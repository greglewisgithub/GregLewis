-- PostgreSQL-only transactional mutation tests. Requires temp validation views created
-- by deploy.sh. All mutations are rolled back. Tests check both rejection and behavior.
SAVEPOINT duplicate_claim;
INSERT INTO hc_bronze.claim_line
SELECT * FROM hc_bronze.claim_line WHERE claim_id='C01' AND line_id=1 AND source_version=2;
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM check_quality WHERE failure='duplicate_claim_version')
 THEN RAISE EXCEPTION 'Duplicate version must fail quality gate'; END IF;
END $$;
ROLLBACK TO SAVEPOINT duplicate_claim;

SAVEPOINT bad_identity;
INSERT INTO hc_bronze.encounter VALUES ('ED99','UNKNOWN','2026-02-12','2026-02-12','ED',0,'PR1',1);
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM check_quality WHERE failure='encounter_crosswalk')
 THEN RAISE EXCEPTION 'Unknown identity must fail quality gate'; END IF;
END $$;
ROLLBACK TO SAVEPOINT bad_identity;

SAVEPOINT late_return;
-- 31 days after IP02 discharge; must not create a readmission for IP02.
INSERT INTO hc_bronze.encounter VALUES ('IP99','E1','2026-02-28','2026-02-28','IP',0,'PR1',1);
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM hc_gold.fct_readmissions WHERE encounter_id='IP02' AND readmitted=0)
 THEN RAISE EXCEPTION 'Day 31 must be excluded'; END IF;
END $$;
ROLLBACK TO SAVEPOINT late_return;

SAVEPOINT new_evidence;
-- New finalized percent evidence for P002 increases March coverage 2/4 -> 3/4.
INSERT INTO hc_bronze.laboratory VALUES ('L99','E2','2026-03-20','A1C_PCT',7.1,'%','FINAL',1);
DO $$ BEGIN
 IF (SELECT SUM(tested_members) FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-03-01') IS DISTINCT FROM 3
 THEN RAISE EXCEPTION 'Valid new evidence must affect appropriate cohort'; END IF;
END $$;
ROLLBACK TO SAVEPOINT new_evidence;

SAVEPOINT suppression_boundary;
-- Adding one eligible member in January/SOUTH moves that cell from two to three.
-- This is only a synthetic threshold behavior check, not a privacy guarantee.
INSERT INTO hc_bronze.enrollment VALUES ('M6','2026-01-01','PB','PR2',1,2);
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM hc_semantic.released_utilization
                WHERE month_start='2026-01-01' AND region='SOUTH' AND eligible_member_months=3)
 THEN RAISE EXCEPTION 'Cell release threshold boundary failed'; END IF;
END $$;
ROLLBACK TO SAVEPOINT suppression_boundary;

-- Ensure all fixture expectations are restored before committing.
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM check_quality) OR EXISTS (SELECT 1 FROM check_metrics)
 THEN RAISE EXCEPTION 'Post-mutation fixture restoration failed'; END IF;
END $$;
