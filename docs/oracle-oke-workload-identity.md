# Oracle OKE workload identity

OpenCost can use the OCI Go SDK's OKE workload identity provider for Oracle Usage API requests. This avoids storing an OCI API private key in the cloud integration configuration.

## Prerequisites

- An OKE **enhanced cluster** with workload identity configured.
- A Kubernetes service account assigned to the OpenCost Pod. The service account token and CA certificate must be mounted at the SDK defaults (`/var/run/secrets/kubernetes.io/serviceaccount/token` and `ca.crt`). Kubernetes normally injects `KUBERNETES_SERVICE_HOST` into the Pod.
- An OCI IAM policy granting that workload permission to read usage reports.
- `OCI_RESOURCE_PRINCIPAL_VERSION=2.2` and `OCI_RESOURCE_PRINCIPAL_REGION` set in the OpenCost container. The region must match the `region` in the cloud integration entry. The SDK uses the environment region for request signing; the configured region is also used in reported cost data.

See Oracle's [OKE workload identity guide](https://docs.oracle.com/en-us/iaas/Content/ContEng/Tasks/contenggrantingworkloadaccesstoresources.htm) for cluster, service-account, and IAM setup details.

## Cloud integration configuration

Add an entry under `oci.usageApi` in `cloud-integration.json`:

```json
{
  "oci": {
    "usageApi": [
      {
        "tenancyID": "ocid1.tenancy.oc1..example",
        "region": "us-ashburn-1",
        "authorizer": {
          "authorizerType": "OCIOkeWorkloadIdentity"
        }
      }
    ]
  }
}
```

Configure the OpenCost Pod to use the matching service account and SDK environment:

```yaml
spec:
  serviceAccountName: opencost-usage-reader
  automountServiceAccountToken: true
  containers:
    - name: opencost
      env:
        - name: OCI_RESOURCE_PRINCIPAL_VERSION
          value: "2.2"
        - name: OCI_RESOURCE_PRINCIPAL_REGION
          value: us-ashburn-1
```

The service account must be in the same namespace as the OpenCost Pod. For the OCI Usage API, grant only the required read permission, scoped to this workload and cluster:

```text
Allow any-user to read usage-reports in tenancy where all {
  request.principal.type = 'workload',
  request.principal.namespace = 'opencost',
  request.principal.service_account = 'opencost-usage-reader',
  request.principal.cluster_id = '<cluster-ocid>'
}
```

Replace the sample namespace, tenancy OCID, region, and cluster OCID with values from your environment. If the service-account CA certificate is mounted at a non-default path, set `OCI_KUBERNETES_SERVICE_ACCOUNT_CERT_PATH` to that path.

The provider is created by the OCI SDK. Authentication setup errors, such as a missing or unsupported `OCI_RESOURCE_PRINCIPAL_VERSION`, are returned when OpenCost initializes the Usage API client.
