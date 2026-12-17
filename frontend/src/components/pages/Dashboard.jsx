import { useEffect, useState } from "react";
import Alert from "@cloudscape-design/components/alert";
import Container from "@cloudscape-design/components/container";
import ContentLayout from "@cloudscape-design/components/content-layout";
import Header from "@cloudscape-design/components/header";
import KeyValuePairs from "@cloudscape-design/components/key-value-pairs";
import Link from "@cloudscape-design/components/link";
import SpaceBetween from "@cloudscape-design/components/space-between";
import Spinner from "@cloudscape-design/components/spinner";

import StartDeletionJob from "../StartDeletionJob";

import {
  daysSinceDateTime,
  findMin,
  formatErrorMessage,
  isEmpty,
  repoUrl
} from "../../utils";

const { region, version } = window.s3f2Settings;

const Dashboard = ({ gateway, navigate }) => {
  const [errorDetails, setErrorDetails] = useState(undefined);
  const [metrics, setMetrics] = useState(undefined);

  useEffect(() => {
    Promise.all([gateway.getQueue(), gateway.getLastJob()])
      .then(([queue, jobs]) =>
        setMetrics({
          queueSize: queue.MatchIds.length,
          daysSinceOldestQueueItem: isEmpty(queue.MatchIds)
            ? "n/a"
            : daysSinceDateTime(findMin(queue.MatchIds, "CreatedAt").CreatedAt),
          daysSinceLastJobRun: isEmpty(jobs.Jobs)
            ? "n/a"
            : daysSinceDateTime(jobs.Jobs[0].JobFinishTime)
        })
      )
      .catch(e => setErrorDetails(formatErrorMessage(e)));
  }, [gateway]);

  const metric = (label, key, href) => ({
    label,
    value: metrics ? (
      <Link variant="awsui-value-large" href={href}>
        {metrics[key]}
      </Link>
    ) : errorDetails ? (
      "-"
    ) : (
      <Spinner />
    )
  });

  return (
    <ContentLayout
      header={
        <Header
          variant="h1"
          actions={
            <StartDeletionJob
              gateway={gateway}
              goToJobDetails={jobId =>
                navigate(`/jobs/${encodeURIComponent(jobId)}`)
              }
            />
          }
        >
          Dashboard
        </Header>
      }
    >
      <SpaceBetween size="l">
        {errorDetails && (
          <Alert type="error" header="An error happened">
            {errorDetails}
          </Alert>
        )}
        <Container
          header={
            <Header
              variant="h2"
              description={`Viewing data from ${region} region`}
            >
              Service overview
            </Header>
          }
        >
          <KeyValuePairs
            columns={4}
            items={[
              metric("Deletion Queue size", "queueSize", "#/queue"),
              metric(
                "Days since oldest Queue Item added",
                "daysSinceOldestQueueItem",
                "#/queue"
              ),
              metric(
                "Days since last job run",
                "daysSinceLastJobRun",
                "#/jobs"
              ),
              {
                label: "Solution Version",
                value: (
                  <Link
                    variant="awsui-value-large"
                    external
                    href={repoUrl("blob/master/CHANGELOG.md")}
                  >
                    {version}
                  </Link>
                )
              }
            ]}
          />
        </Container>
      </SpaceBetween>
    </ContentLayout>
  );
};

export default Dashboard;
