import hashlib
import json
import logging
import time
from datetime import date, datetime, timedelta

import import_declare_test
from requests import Session
from requests.adapters import HTTPAdapter
from solnlib import conf_manager, log, splunk_rest_client
from solnlib.modular_input import checkpointer
from splunklib import binding, modularinput as smi
from urllib3.util import Retry

ADDON_NAME = "TA-dmarcian"
CHECKPOINT_RETENTION_SECONDS = 7 * 24 * 60 * 60




class ExpiringKVStoreCheckpointer(checkpointer.KVStoreCheckpointer):
    """Add seven-day expiry to checkpoints written through update().

    Example checkpoint, we want the expires KV to be stored at the top level
    so that we can filter directly in splunk and not have to fetch the result 
    to parse. 
    {
        "_key": "account_name:timeline:12345",
        "state": '{"ingested": true}',
        "expires": 1796083200
    }

    """
    def update(self, key, state):
        """Save a checkpoint with a top-level Unix expiry timestamp."""
        record = {
            "_key": key,
            "state": state,
            "expires": int(time.time()) + CHECKPOINT_RETENTION_SECONDS,
        }
        # The parent update() only stores _key and state; batch_update()
        # preserves additional fields while serializing state as usual.
        super().batch_update([record])

    def delete_expired(self):
        """
        Delete expired checkpoints.
        Cleanup errors propagate so the caller can log them and continue ingestion.
        """
        query = {"expires": {"$lte": int(time.time())}}
        self._collection_data.delete(query=json.dumps(query))


class Dmarcian:

    def __init__(self, region, api_key):
        """Set regional endpoints, account authorization, and the current local date."""
        self.API_KEY: str = api_key
        self.BASE_URL: str = f"https://{region}.dmarcian.com/api/v1/"
        self.URL_CREATE_DETAIL_VIEWER_REPORT: str = f"{self.BASE_URL}detail-viewer/"
        self.URL_RAW: str = f"{self.BASE_URL}detail-viewer/raw/"
        self.URL_DOMAINS: str = f"{self.BASE_URL}domains/"
        self.URL_DOMAINS_DMARCIAN: str = f"{self.BASE_URL}domains/?domain=dmarcian"
        self.URL_TIMELINE: str = f"{self.BASE_URL}timeline/events/"
        self.URL_TIMELINE_FILTER: str = f"{self.BASE_URL}timeline/event-filters/"
        # self.URL_USERS: str = f"{self.BASE_URL}users/"
        # self.URL_SOURCES: str = f"{self.BASE_URL}sources/"
        # self.URL_SOURCE_DOMAINS: str = f"{self.BASE_URL}source-domains/"
        self.HEADERS: dict[str, str] = {"Authorization": f"Token {api_key}"}
        self.EVENT_TIMESTAMP: float = time.time()
        self.TODAY: date = datetime.now().astimezone().date()


    def __enter__(self):
        """Open an authenticated HTTP session with retries and return this client."""
        self._session = Session()

        retries = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504, 404],
            allowed_methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
        )

        adapter = HTTPAdapter(max_retries=retries)
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)

        self._session.headers.update(self.HEADERS)

        return self


    def __exit__(self, exc_type, exc_value, traceback):
        """Close the HTTP session when leaving the context, including after errors."""
        self._session.close()


    @staticmethod
    def to_unix_timestamp(event_date: str) -> int:
        """Convert an ISO date string to Unix seconds, accepting Z for UTC."""
        return int(datetime.fromisoformat(event_date.replace("Z", "+00:00")).timestamp())

    @staticmethod
    def content_hash(data: dict) -> str:
        """Fingerprint JSON content independently of dictionary key order."""
        serialized = json.dumps(data, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(serialized.encode("utf-8")).hexdigest()

    
    @staticmethod
    def event(event, sourcetype, timestamp, event_writer, input_item):
        """Write one JSON event to the configured index using the supplied Unix timestamp."""
        event_writer.write_event(
            smi.Event(
                data=json.dumps(event), #, ensure_ascii=False, default=str
                index=input_item.get("index"),
                time=int(timestamp),
                sourcetype=sourcetype,
            )
        )


    def json(self, method, url, **kwargs):
        """ Send a request, check its status, and return the decoded JSON """
        response = self._session.request(method, url, timeout=20, **kwargs)
        response.raise_for_status()
        return response.json()


    def detail_viewer_filter(self, days: int, filter_option = "n", **kwargs):
        """Build the payload for the create detail viewer url"""
        payload = {}
        thirty_days_ago = self.TODAY - timedelta(days=days)
        payload["start_date"] = str(thirty_days_ago)
        payload["end_date"] = str(self.TODAY)
        payload["filter_option"] = filter_option
        for key, value in kwargs.items():
            payload[key] = value

        return payload


    def timeline_filter(self, days: int, **kwargs):
        """Build the payload for the timeline"""
        payload = {}
        days_ago = self.TODAY - timedelta(days=days)
        payload["begin"] = str(days_ago)
        payload["end"] = str(self.TODAY)
        for key, value in kwargs.items():
            payload[key] = value

        return payload


    def paginate(self, url):
        """Yield complete JSON pages by following each response's _links.next URL."""
        while url:
            response = self.json("GET", url)
            yield response
            url = response.get("_links", {}).get("next")
    
    
    def process_dmarc_data(self, raw, event_writer, input_item, checkpoints, account_name, logger):
        """Fetch raw report pages and write records without an existing checkpoint.

        Use the account and immutable record ID as the checkpoint key. Derive event
        time from meta_end_date and save the checkpoint after writing each event.
        A failure between writing and checkpointing can cause a duplicate on retry.
        """
        url = raw.get("_links").get("first")

        for page in self.paginate(url):
            results = page.get("results", [])
            for event in results:

                checkpoint_key = f"{account_name}:rua:{event['id']}"
                previously_ingested = checkpoints.get(checkpoint_key)
                if previously_ingested is not None:
                    pass
                else:
                    timestamp = self.to_unix_timestamp(event["meta_end_date"])
                    self.event(event, "dmarc:rua", timestamp, event_writer, input_item)
                    checkpoints.update(checkpoint_key, {"ingested": True})
        
        logger.info("Aggregate reports processed")            


    def active_domains(self, domains, event_writer, input_item, logger):
        active = 0
        inactive = 0
        url = domains.get("_links").get("first")
        for page in self.paginate(url):
            results = page.get("results", [])

            for result in results:
                if result.get("domain_state", "inactive") == "active":
                    active +=1
                else:
                    inactive +=1
        
        timestamp = int(time.time())
        event = {"Acive Domains": active, "Inactive Domains": inactive}
        self.event(event, "dmarc:domain-count", timestamp, event_writer, input_item)
        logger.info("Active domains processed")
        

    def domain_status_old(self, domains, domain_store, logger):
        """Save current domain details using the domain ID as the KV Store key."""
        domain_fields = ["id", "domain", "records_dmarc", "records_spf", "spf_lookup_count"]
        states = ["dmarc_state", "dmarc_message", "spf_state", "spf_message", "dkim_state", "dkim_message"]
        url = domains.get("_links").get("first")

        for page in self.paginate(url):
            results = page.get("results", [])
        
            for result in results:
                temp1 = {key: value for key, value in result.items() if key in domain_fields}
                temp2 = {
                    key: value
                    for key, value in (result.get("states") or {}).items()
                    if key in states
                }
                payload = {
                    **temp1,
                    **temp2,
                    "_key": str(result["id"]),
                    "last_checked": int(time.time()),
                }
                domain_store.batch_save(payload)

        logger.info("Domain details saved to KV Store")

    def domain_status(self, domains, domain_store, event_writer, input_item, logger):
        """Index new or changed domain results and retain their latest snapshot.

        Hash the complete API result before adding collection metadata. Existing
        records without a hash establish a baseline by emitting an initial event.
        Write the event before saving its hash; a save failure can cause a duplicate
        on retry, but an event-write failure must not mark a change as processed.
        """
        
        url = domains.get("_links").get("first")

        for page in self.paginate(url):
            for result in page.get("results", []):
                domain_key = str(result["id"])
                current_hash = self.content_hash(result)
                try:
                    previous = domain_store.query_by_id(domain_key)
                except binding.HTTPError as error:
                    if error.status != 404:
                        raise
                    previous = None

                timestamp = int(time.time())
                changed = previous is None or previous.get("content_hash") != current_hash
                
                if changed:
                    self.event(result, "dmarc:domain-status", timestamp, event_writer, input_item)

                
                payload = {
                    "_key": domain_key,
                    "raw_json": json.dumps(result),
                    "content_hash": current_hash,
                    "last_checked": timestamp,
                    "last_changed": timestamp if changed else previous.get("last_changed", timestamp),
                }
                domain_store.batch_save(payload)

        logger.info("Domain details checked for changes and saved to KV Store")
                

    def process_timeline(self, timeline, event_writer, input_item, checkpoints, account_name, logger):
        url = timeline.get("_links").get("first")

        for page in self.paginate(url):
            results = page.get("results", [])
            for event in results:
                checkpoint_key = f"{account_name}:timeline:{event['id']}"
                previously_ingested = checkpoints.get(checkpoint_key)

                if previously_ingested is not None:
                    pass
                else:
                    timestamp = self.to_unix_timestamp(event["date"])
                    self.event(event, "dmarc:timeline", timestamp, event_writer, input_item)
                    checkpoints.update(checkpoint_key, {"ingested": True})
        logger.info("Timeline processed")

def logger_for_input(input_name: str) -> logging.Logger:
    """Return the input-specific logger named with the lowercase add-on prefix."""
    return log.Logs().get_logger(f"{ADDON_NAME.lower()}_{input_name}")


def get_account_api_key(session_key: str, account_name: str):
    """Read the selected account's decrypted API key using the Splunk session key."""
    cfm = conf_manager.ConfManager(
        session_key,
        ADDON_NAME,
        realm=f"__REST_CREDENTIAL__#{ADDON_NAME}#configs/conf-ta-dmarcian_account",
    )
    account_conf_file = cfm.get_conf("ta-dmarcian_account")
    return account_conf_file.get(account_name).get("api_key")


def get_account_region(session_key: str, account_name: str):
    """Read the selected account's configured dmarcian region from Splunk."""
    cfm = conf_manager.ConfManager(
        session_key,
        ADDON_NAME,
        realm=f"__REST_CREDENTIAL__#{ADDON_NAME}#configs/conf-ta-dmarcian_account",
    )
    account_conf_file = cfm.get_conf("ta-dmarcian_account")
    return account_conf_file.get(account_name).get("region")


def validate_input(definition: smi.ValidationDefinition):
    """Provide the UCC validation hook; no custom validation is currently performed."""
    return


def stream_events(inputs: smi.InputDefinition, event_writer: smi.EventWriter):
    """
    Run each configured input using its account, logging settings, and checkpoints.

    Create a report covering the last five days, retrieve its raw results, and
    process unseen records. Log failures for each input before moving on.

    inputs.inputs is a Python dictionary object like:
    {
      "dmarcian://<input_name>": {
        "account": "<account_name>",
        "disabled": "0",
        "host": "$decideOnStartup",
        "index": "<index_name>",
        "interval": "<interval_value>",
        "python.version": "python3",
      },
    } 
    """
    cleanup_attempted = False
    for input_name, input_item in inputs.inputs.items():
        normalized_input_name = input_name.split("/")[-1]
        logger = logger_for_input(normalized_input_name)
        try:
            account_name = input_item["account"]
            session_key = inputs.metadata["session_key"]
            checkpoints = ExpiringKVStoreCheckpointer(
                collection_name="dmarcian_ingested_ids",
                session_key=session_key,
                app=ADDON_NAME,
            )
            log_level = conf_manager.get_log_level(
                logger=logger,
                session_key=session_key,
                app_name=ADDON_NAME,
                conf_name="ta-dmarcian_settings",
            )
            logger.setLevel(log_level)
            log.modular_input_start(logger, normalized_input_name)

            if not cleanup_attempted:
                cleanup_attempted = True
                try:
                    checkpoints.delete_expired()
                    logger.info("Expired checkpoint cleanup completed.")
                except Exception:
                    logger.exception(
                        "Expired checkpoint cleanup failed; continuing ingestion."
                    )

            api_key = get_account_api_key(session_key, input_item.get("account"))
            region = get_account_region(session_key, input_item.get("account"))

            service = splunk_rest_client.SplunkRestClient(
                session_key,
                ADDON_NAME,
                owner="nobody",
            )
            domain_store = service.kvstore["dmarcian_domains"].data

            with Dmarcian(region=region, api_key=api_key) as dmarcian:
                payload = dmarcian.detail_viewer_filter(5)
                example = dmarcian.json("POST", dmarcian.URL_CREATE_DETAIL_VIEWER_REPORT, json=payload)

                search_token = example.get("search_token")
                raw = dmarcian.json("POST", f"{dmarcian.URL_RAW}{search_token}", json=payload)

                dmarcian.process_dmarc_data(raw, event_writer, input_item, checkpoints, account_name, logger)

                domains = dmarcian.json("GET", dmarcian.URL_DOMAINS)

                dmarcian.active_domains(domains, event_writer, input_item, logger)

                dmarcian.domain_status(domains, domain_store, event_writer, input_item, logger)
                
                # domains_dmarcian = dmarcian.json("GET", dmarcian.URL_DOMAINS_DMARCIAN)

                # dmarcian.domains_dmarcian(domains, event_writer, input_item, logger)

                timeline_filter_payload = dmarcian.timeline_filter(5)
                timeline_filter = dmarcian.json("POST", dmarcian.URL_TIMELINE_FILTER, json=timeline_filter_payload)
                timeline_id = timeline_filter.get("id")
                timeline = dmarcian.json("GET", f"{dmarcian.URL_TIMELINE}?filter_id={timeline_id}")

                dmarcian.process_timeline(timeline, event_writer, input_item, checkpoints, account_name, logger)
                
                """
                create log events ingested
                """
                # log.events_ingested(
                #     logger,
                #     input_name,
                #     sourcetype,
                #     len(data),
                #     input_item.get("index"),
                #     account=input_item.get("account"),
                # )
                log.modular_input_end(logger, normalized_input_name)
        except Exception as e:
            log.log_exception(logger, e, "my custom error type", msg_before="Exception raised while ingesting data for demo_input: ")
