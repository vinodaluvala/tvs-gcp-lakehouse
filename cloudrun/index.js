const fetch = require("node-fetch");
const { GoogleAuth } = require("google-auth-library");

/**
 * CloudEvent handler for GCS → Airflow
 */
exports.gcsTrigger = async (cloudEvent) => {
  console.log("CloudEvent received");

  const data = cloudEvent.data;

  const bucket = data.bucket;
  const name = data.name;

  console.log(`Bucket: ${bucket}`);
  console.log(`File: ${name}`);

  // Safety filter
  if (!name.startsWith("customer/")) {
    console.log("Not a customer file. Ignoring.");
    return;
  }

  // Composer config
  const COMPOSER_WEBSERVER =
    "https://fd7b436c4b004e8aac719f0c0ee7c603-dot-asia-south1.composer.googleusercontent.com/home";

  const DAG_ID = "tvs_bronze_silver_pipeline";

  const payload = {
    conf: {
      bucket: bucket,
      file: name
    }
  };

  const auth = new GoogleAuth({
    scopes: ["https://www.googleapis.com/auth/cloud-platform"],
  });

  const client = await auth.getClient();
  const token = await client.getAccessToken();

  const response = await fetch(
    `${COMPOSER_WEBSERVER}/api/v1/dags/${DAG_ID}/dagRuns`,
    {
      method: "POST",
      headers: {
        Authorization: `Bearer ${token.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(payload),
    }
  );

  const text = await response.text();
  console.log("Airflow response:", response.status, text);
};
