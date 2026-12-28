# Project InsightFlow

One platform for marketing and sales data. It brings together video engagement (Wistia), booked calls (Calendly), new leads (Close CRM) and daily ad spend, alerts the sales team about each new lead, and reports on what works.

![Architecture](docs/architecture/architecture.png)

The full design (architecture, data model, recovery, infrastructure as code) is in `docs/architecture/`.

## How it works

**Real time**
1. Close and Calendly send events to API Gateway (`/crm` and `/calendly`).
2. `webhook_receiver` checks the signature and stores the raw JSON in S3.
3. A new lead waits 10 minutes in an SQS delay queue, so Close can assign an owner.
4. `lead_enricher` adds the owner, saves the merged lead and sends the Slack alert.

**Every day at 7:00 AM EST** (12:00 UTC, one hour after the ad spend file arrives)
1. `ingest` loads new Wistia data and ad spend files.
2. `silver` cleans the data and keeps one row per business key.
3. `gold` builds the star schema and the reporting views.

Each job starts only if the one before it succeeded. Tables switch to the new data only after every table is saved, so a failed run leaves the last good reports in place.

## Folders

| Folder | Contents |
|---|---|
| `infra/` | CloudFormation: `bootstrap.yaml` (one time) and `insightflow.yaml` (everything else) |
| `src/lambdas/` | Webhook receiver and lead enricher |
| `src/glue_jobs/` | The three daily jobs |
| `sql/views.sql` | Reporting views used by the dashboard |
| `dashboard/` | Streamlit app |
| `tests/` | Unit tests and a full pipeline test on made-up data |
| `scripts/` | Deploy, pause, resume, teardown |

## Metrics

| Metric | Definition | View |
|---|---|---|
| Daily calls booked | Calendly bookings per channel per day. A reschedule is not counted again. | `v_channel_daily` |
| Cost per booking (CPB) | Ad spend ÷ calls booked, only for days that have both | `v_channel_daily` |
| Booking time slots | Bookings by hour and weekday, Eastern time | `v_booking_timeslot` |
| Meeting load | Active meetings ÷ number of weeks in the data, per employee | `v_meeting_load` |
| Lead response | Minutes from lead creation to the Slack alert | `v_lead_response` |
| Customer journey | First view, lead and booking dates for people matched by email | `v_customer_journey` |

**Channel of a booking:** the Calendly event type of the three paid campaigns, then `utm_source`, otherwise "Other / organic".

**Known limits**
- Ad spend is only available per channel, so CPB per campaign cannot be calculated.
- Many Wistia viewers are anonymous. The journey numbers cover only people with a known email.
- A lead's channel comes from its funnel name. Funnels that name no platform are shown as "Other / organic".

## Set up

**1. AWS, one time.** In CloudShell (us-east-1), upload `infra/bootstrap.yaml` and run:

```bash
aws cloudformation deploy --stack-name insightflow-bootstrap \
  --template-file bootstrap.yaml --capabilities CAPABILITY_NAMED_IAM
aws cloudformation describe-stacks --stack-name insightflow-bootstrap \
  --query "Stacks[0].Outputs" --output table
```

If it says the GitHub provider already exists, delete the failed stack and add
`--parameter-overrides ExistingOidcProviderArn=arn:aws:iam::<account>:oidc-provider/token.actions.githubusercontent.com`.

**2. GitHub.** Under Settings → Secrets and variables → Actions:

| Type | Name | Value |
|---|---|---|
| Secret | `WISTIA_TOKEN` | Wistia API token |
| Secret | `SLACK_WEBHOOK_URL` | Slack incoming webhook URL |
| Secret | `DASHBOARD_ALLOWED_CIDR` | IP address that may open the dashboard, ending in `/32` |
| Secret | `CLOSE_SIGNATURE_KEY` | From the Close webhook, once created |
| Secret | `CALENDLY_SIGNING_KEY` | From the Calendly webhook, once created |
| Variable | `AWS_DEPLOY_ROLE_ARN` | `DeployRoleArn` from step 1 |
| Variable | `MEDIA_CHANNELS` | Optional: `8hunphufxp=facebook_paid_ads,...` if the video titles do not name the channel |

**3. Deploy.** Push to `main`, or run the "Test and deploy" workflow.

**4. Webhooks.** Send the two URLs from the stack outputs to the SMEs. Add the signing keys they return as secrets and run the workflow again. Until then the API answers 503, and Close and Calendly keep retrying.

**5. First run.** Glue → Workflows → `insightflow-daily` → Run.

## Recovery

| Problem | What to do |
|---|---|
| A daily job failed | Fix the cause, then Glue → Workflows → select the run → Resume. Re-running is always safe. |
| Leads stuck in the dead-letter queue | SQS → `insightflow-leads-dlq` → Start DLQ redrive |
| Older Wistia data is needed | Run `insightflow-1-ingest` with `--start_date YYYY-MM-DD` |
| Calendly stopped sending | It switches a webhook off after 24 hours of failures. Ask the SME to create it again. |

## Tests

```bash
pip install -r requirements-dev.txt   # needs Java 17
pytest
```

## Costs

Everything is pay per use except the dashboard server. `scripts/pause.sh` stops the server and the daily run; `scripts/teardown.sh` deletes the whole environment and its data.
