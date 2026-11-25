# dmarcian-splunk

ucc-gen build --source TA-dmarcian/package --ta-version 0.0.5 --python-binary-name "$VIRTUAL_ENV/bin/python" --overwrite

ucc-gen package --path output/TA-dmarcian


## 1. Activate your existing environment and install UCC

   Run from the dmarcian-splunk terminal:

   source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install splunk-add-on-ucc-framework
ucc-gen --help

   These follow Splunk’s UCC setup instructions (https://splunk.github.io/addonfactory-ucc-generator/quickstart/).
## 2. Generate the starter add-on

   ucc-gen init \
  --addon-name TA-dmarcian \
  --addon-display-name "dmarcian Add-on for Splunk" \
  --addon-input-name dmarcian

   This creates a TA-dmarcian/ directory inside this repository. The main files we’ll work with are:
   - globalConfig.json: defines the configuration and input UI.
   - package/: contains source files included in the add-on.

   UCC generates the initial modular input code; we’ll extend it to collect dmarcian data. See UCC commands (https://splunk.github.io/addonfactory-ucc-generator/commands/).
## 3. Build and package the starter

   From the repository root:

   ucc-gen build --source TA-dmarcian/package --ta-version 0.0.1
   ucc-gen package --path output/TA-dmarcian

   The resulting archive can be installed on your development Splunk instance through Apps → Manage Apps → Install app from file. Build and installation guide (https://splunk.github.io/addonfactory-ucc-generator/quickstart/)


   ## Check KV Store
   docker exec -it -u splunk splunk curl \
     --insecure \
     --user admin \
     'https://localhost:8089/servicesNS/nobody/TA-dmarcian/storage/collections/data/dmarcian_ingested_ids?limit=10'

  ## Delete KV Store contents
  docker exec -it -u splunk splunk curl   --insecure   --user admin   --request DELETE   'https://localhost:8089/servicesNS/nobody/TA-dmarcian/storage/collections/data/dmarcian_ingested_ids'

  ## view KV Collections

  | inputlookup dmarcian_domains
  | convert ctime(last_checked)
  | table id domain records_dmarc records_spf spf_lookup_count dmarc_state spf_state dkim_state last_checked
  
  For one domain:
  
  | inputlookup dmarcian_domains
  | search domain="example.com"

  | inputlookup dmarcian_ingested_ids
  | eval checkpoint_key = _key
  | convert timeformat="%d/%m/%Y %H:%M:%S" ctime(expires)
  | table checkpoint_key state expires

  ## view logs report
  search logs index=_internal source=*ta-dmarcian*