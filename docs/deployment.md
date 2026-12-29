# Deployment decisions

- **Production** runs on OpenShift. **Local deployments** use kind. There is no local OpenShift.
- **Manifests** use Kustomize, through `kubectl apply -k` or `oc apply -k`: a common base and one overlay per environment. No Helm. This repository contains only generic overlays, such as the one for kind. Real environment overlays are kept outside it.
- **Traffic inside the cluster** is encrypted with mTLS by the platform. The programs do not implement it.
- **Connections to Pulsar** use client certificates, handled by the programs. Insecure connections are refused unless explicitly enabled for local use.
- **Certificates** are mounted at run time from secrets, never included in images. Local tests generate throwaway certificates.
- **Containers run as any user:** no root, no fixed user ID, no added privileges, and writes only to mounted volumes. The kind overlay enforces the Kubernetes `restricted` Pod Security Standard and tests with an arbitrary user ID, because kind does not do this by default.
