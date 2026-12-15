# Magalu Cloud cost ingestion

OpenCost reads actual daily costs from the [Magalu Cloud Consumption API](https://docs.magalu.cloud/api/consumption). This is separate from the public SKU catalog used for Kubernetes node and volume pricing.

Create a Magalu API key with access to **Magalu Cloud > tally-consumption-api**. Add it to `cloud-integration.json` under `CONFIG_PATH` (by default, `/var/configs/cloud-integration.json`):

```json
{
  "magalu": {
    "usageApi": [
      {
        "accountID": "your-billing-account-id",
        "apiKey": "your-api-key"
      }
    ]
  }
}
```

Set `CLOUD_COST_ENABLED=true`. For the admin cloud configuration API with `type=magaluusage`, submit a single entry as the request body:

```json
{
  "accountID": "your-billing-account-id",
  "apiKey": "your-api-key"
}
```

The account ID must match the API's `BillingAccountId`. Keep the integration file in a Kubernetes Secret or another protected location. Exported configurations redact `apiKey`.

The integration requests only the configured account, not billing-group sub-accounts. Amounts remain in BRL; OpenCost CloudCost records do not carry a currency field, so avoid combining these amounts with providers reported in other currencies without conversion outside this integration. Magalu publishes complete daily data for the previous day; the current day can be partial.
