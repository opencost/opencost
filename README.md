[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/6219/badge)](https://www.bestpractices.dev/projects/6219)
[![Gurubase](https://img.shields.io/badge/Gurubase-Ask%20OpenCost%20Guru-006BFF)](https://gurubase.io/g/opencost)

![](./opencost-header.png)

# OpenCost

**See what your Kubernetes workloads and cloud services cost, down to the pod.**

OpenCost shows you real-time and historical spend by cluster, namespace, team, or app, so you can find waste and show each team what they spend. It's free, open source ([Apache 2.0](LICENSE)), and a [CNCF](https://www.cncf.io/projects/opencost/) project.

[![OpenCost UI Walkthrough](./ui/src/thumbnail.png)](https://youtu.be/lCP4Ci9Kcdg)
*Tour the OpenCost UI*

## Quick start

You need a Kubernetes cluster and [Helm](https://helm.sh/).

1. Install Prometheus, which OpenCost uses to collect and store metrics:

   ```bash
   helm install prometheus --repo https://prometheus-community.github.io/helm-charts prometheus \
     --namespace prometheus-system --create-namespace \
     --set prometheus-pushgateway.enabled=false \
     --set alertmanager.enabled=false \
     -f https://raw.githubusercontent.com/opencost/opencost/develop/kubernetes/prometheus/extraScrapeConfigs.yaml
   ```

2. Install OpenCost:

   ```bash
   helm install opencost --repo https://opencost.github.io/opencost-helm-chart opencost \
     --namespace opencost --create-namespace
   ```

3. Open the UI:

   ```bash
   kubectl port-forward --namespace opencost service/opencost 9003 9090
   ```

   Then go to [http://localhost:9090](http://localhost:9090). Costs start showing up within a few minutes.

Running in AWS, Azure, or GCP? [Connect your cloud bill](https://www.opencost.io/docs/configuration/) for exact prices and out-of-cluster costs. Already have Prometheus, or running it sharded? See the [Prometheus guide](https://www.opencost.io/docs/installation/prometheus). For every option, see the [install guide](https://www.opencost.io/docs/installation/install).

## What you get

- **Cost by Kubernetes concept**: cluster, node, namespace, controller, service, or pod, in real time
- **Every resource priced**: CPU, GPU, memory, persistent volumes, and load balancers
- **Live cloud prices** from AWS, Azure, and GCP billing APIs, or your own prices for on-prem clusters
- **Cloud costs outside the cluster**, like object storage and databases, across providers
- **AI inference costs** for [vLLM](https://vllm.ai/)-based deployments ([llm-d](https://llm-d.ai/) and compatible): cost per million tokens, KV cache-aware pricing, and shared infrastructure split ([learn more](docs/inference-cost-tracking.md))
- **Carbon costs** for cloud resources
- **External costs** like Datadog, through [OpenCost Plugins](https://github.com/opencost/opencost-plugins)

## Use your cost data

- [UI](https://www.opencost.io/docs/installation/ui)
- [API](https://www.opencost.io/docs/integrations/api)
- [`kubectl cost`](https://www.opencost.io/docs/integrations/kubectl-cost)
- [Prometheus metrics](https://www.opencost.io/docs/integrations/prometheus)
- [MCP server for AI agents](https://www.opencost.io/docs/integrations/mcp): the Helm chart turns it on at port 8081. Point your MCP client at it:

  ```json
  {
    "mcpServers": {
      "opencost": { "type": "http", "url": "http://localhost:8081" }
    }
  }
  ```

  To turn it off, install with `--set opencost.mcp.enabled=false`.

## Contributing

We :heart: pull requests! [`CONTRIBUTING.md`](CONTRIBUTING.md) shows how to build OpenCost, run it locally, and send changes. The web UI lives in [opencost/opencost-ui](https://github.com/opencost/opencost-ui), and the cost model behind OpenCost is written up in the [specification](/spec/).

## Community

Questions, stuck, or want to help? Say hi in [#opencost](https://cloud-native.slack.com/archives/C03D56FPD4G) on [CNCF Slack](https://slack.cncf.io/), or join the biweekly [OpenCost Working Group meeting](https://docs.google.com/document/d/1hDl-t7hCNN4MlDoloojTsVH0Mso-9H2p1TYPlmMeSUM/edit) (see the [community calendar](https://bit.ly/opencost-calendar)).

## FAQ

See the [FAQ](https://www.opencost.io/docs/FAQ), including how OpenCost relates to Kubecost, which originally built and open sourced it.
