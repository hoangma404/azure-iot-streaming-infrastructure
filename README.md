\# Azure IoT Streaming Infrastructure



Infrastructure-as-Code (IaC) project for provisioning and managing the Azure infrastructure used by an IoT streaming data pipeline.



This repository uses \*\*Terraform\*\* and the \*\*AzureRM provider\*\* to manage Azure resources, including virtual machines, networking, storage, managed identities, and access control.



\## 1. Project Overview



The project provisions the cloud infrastructure for an IoT streaming system that collects sensor data, processes streaming records, detects anomalies, and displays monitoring information through a dashboard.



The infrastructure is split across two Azure virtual machines:



\- \*\*Main VM:\*\* Runs MQTT, Kafka, the MQTT-to-Kafka bridge, the storage consumer, and the dashboard.

\- \*\*Spark VM:\*\* Runs the PySpark processing workload separately from the main streaming services.



This separation allows the Spark workload to use dedicated compute resources without competing directly with the MQTT and Kafka services.



\### Technologies



| Technology | Purpose |

|---|---|

| Microsoft Azure | Cloud infrastructure |

| Terraform | Infrastructure as Code |

| Azure CLI | Azure authentication and management |

| Ubuntu 22.04 | Virtual machine operating system |

| Docker | Container runtime |

| K3s / Kubernetes | Container orchestration |

| Azure Blob Storage | Raw and processed data storage |

| Managed Identity | Passwordless authentication to Azure services |



\## 2. System Architecture



```text

&#x20;                        Azure

&#x20;                          |

&#x20;            +-------------+-------------+

&#x20;            |                           |

&#x20;      Main VM                        Spark VM

&#x20;  vm-iot-streaming                 vm-iot-spark

&#x20;  2 vCPU / 8 GiB                  4 vCPU / 16 GiB

&#x20;            |                           |

&#x20;    +-------+--------+           +------+------+

&#x20;    |       |        |           |             |

&#x20; MQTT    Kafka   Dashboard    PySpark       Managed

&#x20;Broker          Streamlit    Processor     Identity

&#x20;    |

&#x20;MQTT-to-Kafka Bridge

&#x20;    |

&#x20;Storage Consumer

&#x20;    |

&#x20;    +-------------------------------+

&#x20;                                    |

&#x20;                             Azure Blob Storage

&#x20;                                    |

&#x20;                         +----------+----------+

&#x20;                         |          |          |

&#x20;                       Raw      Processed   Anomalies

```



The two VMs share an Azure Virtual Network and communicate through their private IP addresses.



\*\*Important:\*\* This repository provisions Azure infrastructure. Application deployment, Kubernetes resources, Docker images, and application configuration are managed separately.



\## 3. Azure Infrastructure



The following resources are managed by Terraform.



\### Resource Group and Storage



| Resource | Name / Configuration |

|---|---|

| Resource Group | `rg-iot-streaming` |

| Storage Account | `stiotstreaming2026` |

| Storage Account SKU | Standard\_LRS |

| Storage Account tier | Cool |

| Container | `iot-raw` |

| Container | `iot-processed` |

| Container | `iot-anomalies` |

| Shared Key Authorization | Disabled |



\### Virtual Machines



| Property | Main VM | Spark VM |

|---|---|---|

| Name | `vm-iot-streaming` | `vm-iot-spark` |

| OS | Ubuntu 22.04 | Ubuntu 22.04 |

| Size | Standard\_B2as\_v2 | Standard\_B4as\_v2 |

| vCPU | 2 | 4 |

| Memory | 8 GiB | 16 GiB |

| OS Disk | 30 GB | 30 GB |

| Authentication | SSH public key | SSH public key |

| Managed Identity | System-assigned | System-assigned |



Both VMs use the same virtual network:



\- VNet: `vm-iot-streamingVNET`

\- Subnet: `vm-iot-streamingSubnet`

\- VNet address space: `10.0.0.0/16`

\- Subnet address space: `10.0.0.0/24`



\### Identity and Access Management



Both VMs use system-assigned managed identities to authenticate to Azure Blob Storage.



The assigned role is:



\- `Storage Blob Data Contributor`



The Storage Account has Shared Key Authorization disabled. Applications should use Microsoft Entra ID authentication through managed identity rather than storage account keys or connection strings.



\## 4. Repository Structure



```text

iot-streaming-infrastructure/

│

├── README.md

├── .gitignore

├── .terraform.lock.hcl

│

├── main.tf

├── versions.tf

├── providers.tf

├── variables.tf

├── network.tf

├── compute.tf

├── storage.tf

├── access.tf

│

├── update-my-ip.ps1

│

├── vm-admin.pub

└── spark-admin.pub

```



\### Terraform Files



| File | Responsibility |

|---|---|

| `main.tf` | Resource Group |

| `versions.tf` | Terraform and provider version constraints |

| `providers.tf` | AzureRM provider configuration |

| `variables.tf` | Input variables and validation |

| `network.tf` | VNet, subnet, NSGs, security rules, public IPs, and NICs |

| `compute.tf` | Main and Spark virtual machines |

| `storage.tf` | Storage Account and Blob containers |

| `access.tf` | Managed identities and RBAC role assignments |

| `update-my-ip.ps1` | Dynamic public IP update and Terraform plan generation |

| `.terraform.lock.hcl` | Locked provider versions |



\### Local Files Not Committed to Git



The following files are intentionally excluded from version control:



\- `.terraform/`

\- `terraform.tfstate`

\- `terraform.tfstate.backup`

\- `terraform.tfvars`

\- `tfplan`



These files contain local provider data, infrastructure state, environment-specific values, or saved execution plans.



Do not commit Terraform state, variable files, or saved plans to a public repository.



\## 5. Prerequisites



Install the following tools on your workstation:



\- Terraform CLI (version 1.5.0 or later)

\- Azure CLI

\- Git

\- PowerShell



You also need:



\- An Azure subscription.

\- Permission to create and manage the required Azure resources.

\- SSH public keys for both virtual machines.



\## 6. Authentication and Initialization



Open PowerShell in the repository directory:



```powershell

cd C:\\iot-streaming-infrastructure

```



Sign in to Azure:



```powershell

az login

```



Check the active subscription:



```powershell

az account show --output table

```



Select the intended subscription if necessary:



```powershell

az account set --subscription "<SUBSCRIPTION\_ID>"

```



Create or update the local Terraform variable file:



```hcl

allowed\_client\_ip = "YOUR\_PUBLIC\_IP/32"

```



Save it as `terraform.tfvars`.



Initialize Terraform:



```powershell

terraform init

```



Check formatting and configuration:



```powershell

terraform fmt -check

terraform validate

```



\## 7. Terraform Workflow



Terraform is used to manage the lifecycle of Azure infrastructure.



\### 7.1 Review the Current Infrastructure



Check the resources tracked by Terraform:



```powershell

terraform state list

```



Compare the configuration with the actual Azure infrastructure:



```powershell

terraform plan

```



\### 7.2 Generate a Saved Plan



```powershell

terraform plan -out=tfplan

```



Review the saved plan:



```powershell

terraform show tfplan

```



Only apply after reviewing the proposed changes:



```powershell

terraform apply tfplan

```



Never apply a plan without understanding its resource changes, especially resource deletion or replacement.



\### 7.3 Check for Infrastructure Drift



Run:



```powershell

terraform plan

```



If Terraform reports:



```text

No changes. Your infrastructure matches the configuration.

```



the real infrastructure matches the Terraform configuration for the resources currently managed in state.



\## 8. Dynamic Public IP Management



The workstation's public IPv4 address may change over time.



The `update-my-ip.ps1` script automates the process of updating the allowed client IP address in Terraform.



Run:



```powershell

Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass

.\\update-my-ip.ps1

```



The script performs the following operations:



1\. Retrieves the current public IPv4 address.

2\. Verifies the active Azure subscription.

3\. Updates `terraform.tfvars` with the new `/32` CIDR.

4\. Generates a saved Terraform plan.

5\. Reads the plan in JSON format and summarizes resource actions.

6\. Warns if destructive changes are detected.



The script does \*\*not\*\* execute `terraform apply` automatically.



Review the generated plan before applying it manually:



```powershell

terraform show tfplan

terraform apply tfplan

```



The dynamic IP configuration is intended to update the source IP restrictions on the relevant Network Security Group rules.



\## 9. Security



Security measures implemented in this infrastructure include:



\- SSH authentication using public keys.

\- SSH inbound access restricted to the workstation's public IP.

\- Network Security Group rules restricting access to selected services.

\- Azure Managed Identity for VM-to-Blob authentication.

\- Azure RBAC for Blob Storage access.

\- Storage Account Shared Key Authorization disabled.

\- HTTPS-only storage access.

\- Minimum TLS version 1.2.

\- Terraform state, variable files, and saved plans excluded from Git.



Do not commit private SSH keys, storage credentials, connection strings, Terraform state, or environment-specific secrets.



\## 10. Cost Management



Azure virtual machines continue to incur compute charges while running.



When the system is not being used, deallocate both VMs to reduce compute costs:



```powershell

az vm deallocate `

&#x20; --resource-group rg-iot-streaming `

&#x20; --name vm-iot-streaming

```



```powershell

az vm deallocate `

&#x20; --resource-group rg-iot-streaming `

&#x20; --name vm-iot-spark

```



Start them again when needed:



```powershell

az vm start `

&#x20; --resource-group rg-iot-streaming `

&#x20; --name vm-iot-streaming

```



```powershell

az vm start `

&#x20; --resource-group rg-iot-streaming `

&#x20; --name vm-iot-spark

```



Deallocating a VM does not delete its disks or other associated Azure resources. Storage, disks, public IPs, and other resources may continue to incur charges.



Always check actual Azure billing and usage.



\## 11. Project Scope and Limitations



This repository manages the Azure infrastructure layer:



\- Resource Group

\- Virtual Network and subnet

\- Network Security Groups

\- Network interfaces and public IPs

\- Virtual machines

\- Storage Account and Blob containers

\- Managed identities and RBAC assignments



The following application-level components are managed separately:



\- Docker images and containers

\- K3s clusters

\- Kubernetes Deployments and StatefulSets

\- MQTT and Kafka configuration

\- PySpark application

\- Streamlit dashboard



Terraform infrastructure provisioning and application deployment are separate operational layers in this project.



\## 12. Current Infrastructure Status



The Terraform configuration has been imported and synchronized with the existing Azure resources.



The current configuration has been validated, and the latest Terraform plan reported no infrastructure changes.



The repository also includes a PowerShell script for dynamic client IP management and safe plan generation.



\---



\*\*Project:\*\* Azure IoT Streaming Infrastructure  

\*\*Infrastructure as Code:\*\* Terraform  

\*\*Cloud Provider:\*\* Microsoft Azure



