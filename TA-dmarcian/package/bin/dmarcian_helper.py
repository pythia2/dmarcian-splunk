import json
import logging
import time
from datetime import date, datetime, timedelta

import import_declare_test
from requests import Session
from requests.adapters import HTTPAdapter
from solnlib import conf_manager, log
from solnlib.modular_input import checkpointer
from splunklib import modularinput as smi
from urllib3.util import Retry

ADDON_NAME = "TA-dmarcian"

class Dmarcian:
    def __init__(self, region, api_key):
        """Set regional endpoints, account authorization, and the current local date."""
        self.API_KEY: str = api_key
        self.BASE_URL: str = f"https://{region}.dmarcian.com/api/v1/"
        self.URL_CREATE_DETAIL_VIEWER_REPORT: str = f"{self.BASE_URL}detail-viewer/"
        self.URL_RAW: str = f"{self.BASE_URL}detail-viewer/raw/"
        self.URL_DOMAINS: str = f"{self.BASE_URL}domains/"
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

    def json(self, method, url, **kwargs):
        """ Send a request, check its status, and return the decoded JSON """
        response = self._session.request(method, url, timeout=20, **kwargs)
        response.raise_for_status()
        return response.json()
    
    def event(self, event, sourcetype, timestamp, event_writer, input_item):        
        """Write one JSON event to the configured index using the supplied Unix timestamp."""
        event_writer.write_event(
            smi.Event(
                data=json.dumps(event), #, ensure_ascii=False, default=str
                index=input_item.get("index"),
                time=int(timestamp),
                sourcetype=sourcetype,
            )
        )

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

                checkpoint_key = f"{account_name}:{event['id']}"
                previously_ingested = checkpoints.get(checkpoint_key)
                if previously_ingested is not None:
                    pass
                else:
                    end_date = event["meta_end_date"].replace("Z", "+00:00")
                    timestamp = int(datetime.fromisoformat(end_date).timestamp())
                    self.event(event, "dmarc:rua", timestamp, event_writer, input_item)
                    checkpoints.update(checkpoint_key, {"ingested": True})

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
    for input_name, input_item in inputs.inputs.items():
        normalized_input_name = input_name.split("/")[-1]
        logger = logger_for_input(normalized_input_name)
        try:
            account_name = input_item["account"]
            session_key = inputs.metadata["session_key"]
            checkpoints = checkpointer.KVStoreCheckpointer(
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

            api_key = get_account_api_key(session_key, input_item.get("account"))
            region = get_account_region(session_key, input_item.get("account"))

            with Dmarcian(region=region, api_key=api_key) as dmarcian:
                payload = dmarcian.detail_viewer_filter(5)
                example = dmarcian.json("POST", dmarcian.URL_CREATE_DETAIL_VIEWER_REPORT, json=payload)

                search_token = example.get("search_token")
                raw = dmarcian.json("POST", f"{dmarcian.URL_RAW}{search_token}", json=payload)

                dmarcian.process_dmarc_data(raw, event_writer, input_item, checkpoints, account_name, logger)

                domains = dmarcian.json("GET", dmarcian.URL_DOMAINS)

                dmarcian.active_domains(domains, event_writer, input_item, logger)
                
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
