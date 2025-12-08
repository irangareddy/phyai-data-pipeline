# GCP Setup Instructions for Cloud Data Pipeline

This document provides the `gcloud` CLI commands to set up the Google Cloud Platform (GCP) environment for our data pipeline.

**Prerequisites:**

*   You must have the [Google Cloud SDK](https://cloud.google.com/sdk/docs/install) installed and configured on your local machine.
*   You must be authenticated with GCP. You can do this by running `gcloud auth login`.

---

### 1. Create a New GCP Project

First, you need to create a new GCP project. Choose a unique `PROJECT_ID` for your project.

**Command:**
```bash
gcloud projects create YOUR_PROJECT_ID
```

**Explanation:**
*   `gcloud projects create`: This is the command to create a new GCP project.
*   `YOUR_PROJECT_ID`: Replace this with a unique ID for your project (e.g., `phyai-data-pipeline`).

---

### 2. Set the Active Project

Next, set the newly created project as your active project for all subsequent `gcloud` commands.

**Command:**
```bash
gcloud config set project YOUR_PROJECT_ID
```

**Explanation:**
*   `gcloud config set project`: This command sets the active project in your local `gcloud` configuration.

---

### 3. Enable Necessary APIs

You need to enable the APIs for the services we will be using in our pipeline.

**Command:**
```bash
gcloud services enable \
  storage.googleapis.com \
  cloudfunctions.googleapis.com \
  bigquery.googleapis.com \
  composer.googleapis.com
```

**Explanation:**
*   `gcloud services enable`: This command enables the specified APIs for your project.
*   `storage.googleapis.com`: Google Cloud Storage API.
*   `cloudfunctions.googleapis.com`: Google Cloud Functions API.
*   `bigquery.googleapis.com`: Google BigQuery API.
*   `composer.googleapis.com`: Google Cloud Composer API.

---

### Next Steps

Once you have executed these commands, your GCP project will be ready for the next steps in the pipeline implementation, which are:

1.  **Create a GCS bucket.**
2.  **Upload the data to the GCS bucket.**
3.  **Create a BigQuery dataset and tables.**

Please let me know once you have completed these steps, and I will proceed with the next phase of the implementation.
