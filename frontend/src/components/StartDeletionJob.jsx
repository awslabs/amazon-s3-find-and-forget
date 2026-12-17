import { useState } from "react";
import Alert from "@cloudscape-design/components/alert";
import Box from "@cloudscape-design/components/box";
import Button from "@cloudscape-design/components/button";
import KeyValuePairs from "@cloudscape-design/components/key-value-pairs";
import Modal from "@cloudscape-design/components/modal";
import SpaceBetween from "@cloudscape-design/components/space-between";
import Spinner from "@cloudscape-design/components/spinner";

import { formatErrorMessage } from "../utils";

const retentionPolicy = days =>
  `Retain ${
    !days ? "indefinitely" : "for " + (days === 1 ? "1 day" : days + " days")
  }`;

const StartDeletionJob = ({ gateway, goToJobDetails }) => {
  const [error, setError] = useState(undefined);
  const [starting, setStarting] = useState(false);
  const [summary, setSummary] = useState(undefined);
  const [visible, setVisible] = useState(false);

  const open = async () => {
    setError(undefined);
    setSummary(undefined);
    setVisible(true);
    try {
      const [{ Settings }, { DataMappers }] = await Promise.all([
        gateway.getSettings(),
        gateway.getDataMappers()
      ]);

      setSummary([
        { label: "Data Mappers Count", value: DataMappers.length },
        {
          label: "Job Details Retention Policy",
          value: retentionPolicy(Settings.JobDetailsRetentionDays)
        },
        {
          label: "Athena Concurrency Limit",
          value: Settings.AthenaConcurrencyLimit
        },
        {
          label: "Athena Query Max Retries",
          value: Settings.AthenaQueryMaxRetries
        },
        {
          label: "Query Execution Wait Duration (Seconds)",
          value: Settings.QueryExecutionWaitSeconds
        },
        {
          label: "Query Queue Wait Duration (Seconds)",
          value: Settings.QueryQueueWaitSeconds
        },
        {
          label: "Deletion Tasks Max Number",
          value: Settings.DeletionTasksMaxNumber
        },
        {
          label: "Forget Queue Wait Duration (Seconds)",
          value: Settings.ForgetQueueWaitSeconds
        }
      ]);
    } catch (e) {
      setError(formatErrorMessage(e));
    }
  };

  const close = () => setVisible(false);

  const startJob = async () => {
    setError(undefined);
    setStarting(true);
    try {
      const job = await gateway.processQueue();
      setVisible(false);
      goToJobDetails(job.Id);
    } catch (e) {
      setError(formatErrorMessage(e));
    } finally {
      setStarting(false);
    }
  };

  return (
    <>
      <Button variant="primary" onClick={open}>
        Start a Deletion Job
      </Button>
      <Modal
        visible={visible}
        size="large"
        header="Start a Deletion Job"
        onDismiss={close}
        footer={
          <Box float="right">
            <SpaceBetween direction="horizontal" size="xs">
              <Button variant="link" onClick={close}>
                Cancel
              </Button>
              <Button
                variant="primary"
                disabled={!summary}
                loading={starting}
                onClick={startJob}
              >
                Start a Deletion Job
              </Button>
            </SpaceBetween>
          </Box>
        }
      >
        <SpaceBetween size="l">
          {error && (
            <Alert type="error" header="An Error Occurred">
              {error}
            </Alert>
          )}
          {summary && (
            <SpaceBetween size="l">
              <Alert type="info">
                Are you sure you want to start a new Deletion Job with the
                current configuration?
              </Alert>
              <KeyValuePairs columns={2} items={summary} />
            </SpaceBetween>
          )}
          {!summary && !error && (
            <Box textAlign="center">
              <Spinner size="large" />
            </Box>
          )}
        </SpaceBetween>
      </Modal>
    </>
  );
};

export default StartDeletionJob;
