require('dotenv').config({ quiet: true });
const fs = require('fs');
const path = require('path');

const REGISTRY_URL = process.env.SCHEMA_REGISTRY_URL;
const REGISTRY_KEY = process.env.SCHEMA_REGISTRY_API_KEY;
const REGISTRY_SECRET = process.env.SCHEMA_REGISTRY_API_SECRET;

const schemas = [
  { subject: 'orders.placed-value', file: 'order-placed.avsc' },
  { subject: 'orders.enriched-value', file: 'order-enriched.avsc' },
  { subject: 'payments.processed-value', file: 'payment-processed.avsc' },
  { subject: 'inventory.reserved-value', file: 'inventory-reserved.avsc' },
  { subject: 'shipping.scheduled-value', file: 'shipping-scheduled.avsc' },
];

async function registerSchema(subject, schemaFile) {
  const schema = fs.readFileSync(path.join(__dirname, 'schemas', schemaFile), 'utf8');

  const response = await fetch(`${REGISTRY_URL}/subjects/${subject}/versions`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/vnd.schemaregistry.v1+json',
      'Authorization': 'Basic ' + Buffer.from(`${REGISTRY_KEY}:${REGISTRY_SECRET}`).toString('base64'),
    },
    body: JSON.stringify({ schemaType: 'AVRO', schema }),
  });

  const result = await response.json();
  console.log(`${subject}: ${response.ok ? 'registered (id: ' + result.id + ')' : 'FAILED - ' + JSON.stringify(result)}`);
}

async function main() {
  for (const { subject, file } of schemas) {
    await registerSchema(subject, file);
  }
}

main().catch(console.error);
