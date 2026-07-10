import logging
import os
from identify_scope import identify_scope
from update_recommended_classification import update_recommended_classification
from update_dataplex_aspect import update_dataplex_aspects
from attach_policy_tags import attach_policy_tags
# import google.cloud.logging

# Configure logging format and level
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

logger.info("Initializing application and loading configurations...")
# Configuration
GOVERNANCE_PROJECT = "dmgcp-del-181"
CURATED_PROJECT = "dmgcp-del-181"
LOCATION = "us-central1"
INPUT_MAPPING_TABLE = f"{CURATED_PROJECT}.sensitive_data_protection_discovery.infotype_mapping_local"
OUTPUT_RECOMMENDED_TABLE = f"{CURATED_PROJECT}.sensitive_data_protection_discovery.recommended_classification"
DLP_RESULTS_TABLE = f"{CURATED_PROJECT}.sensitive_data_protection_discovery.discovery_profiles"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SCOPE_FILE = os.path.join(BASE_DIR, "scope.yaml")

def run_classification_pipeline():
    # """End-to-end orchestration of the data classification demo."""
    logging.info("Starting Data Classification Pipeline...")
    try:
        # Step 1: Identify targets from scope.yaml
        targets, dataset_location = identify_scope(SCOPE_FILE)
        if not targets:
            logging.warning("No targets identified. Check your scope.yaml file.")
            return

        # Initialize summary counters
        total_dataplex_updates = 0
        total_policy_tag_updates = 0

        # Step 2: Map DLP findings via SQL aggregation (Batch Update)
        # Moved outside the loop to update the recommendations table once for all targets.
        # This avoids the 'last-writer-wins' bug caused by CREATE OR REPLACE TABLE in a loop.
        update_recommended_classification(
            governance_project=GOVERNANCE_PROJECT,
            curated_project=CURATED_PROJECT,
            target_project_id=targets[0]["project_id"], # Context for the project
            location=LOCATION,
            dataset_id=targets[0]["dataset_id"],
            table_id=targets[0]["table_id"],
            mapping_table=INPUT_MAPPING_TABLE,
            recommended_table=OUTPUT_RECOMMENDED_TABLE,
            dlp_results_table=DLP_RESULTS_TABLE
        )

        for target in targets:
            p_id = target["project_id"]
            d_id = target["dataset_id"]
            t_id = target["table_id"]

            print(f"\n{'='*20}\nProcessing: {p_id}.{d_id}.{t_id}\n{'='*20}")
            # Step 3: Synchronize recommendations to Dataplex column aspects
            dataplex_count = update_dataplex_aspects(
                governance_project=GOVERNANCE_PROJECT,
                target_project_id=p_id,
                curated_project=CURATED_PROJECT,
                location=dataset_location,
                recommended_table=OUTPUT_RECOMMENDED_TABLE,
                dataset_id=d_id,
                table_id=t_id
            )
            total_dataplex_updates += dataplex_count

            # # Step 4: Attach BigQuery Policy Tags based on the mapping
            # policy_tag_count, _ = attach_policy_tags(
            #     governance_project=GOVERNANCE_PROJECT,
            #     curated_project=CURATED_PROJECT,
            #     target_project_id=p_id,
            #     recommended_table=OUTPUT_RECOMMENDED_TABLE,
            #     mapping_table=INPUT_MAPPING_TABLE,
            #     dataset_id=d_id,
            #     table_id=t_id
            # )
            # total_policy_tag_updates += policy_tag_count

        # logging.info(f"Pipeline completed. Updated {total_dataplex_updates} Dataplex aspects and {total_policy_tag_updates} Policy Tag assignments.")
        logging.info(f"Pipeline completed. Updated {total_dataplex_updates} Dataplex aspects.")
    except Exception as e:
        logging.error(f"Pipeline failed: {e}", exc_info=True)

if __name__ == "__main__":
    # Connects Python's built-in logging module natively to Google Cloud Logging
    # client = google.cloud.logging.Client()
    # client.setup_logging()
    logger.info("Executing script as a standalone job...")
    run_classification_pipeline()
