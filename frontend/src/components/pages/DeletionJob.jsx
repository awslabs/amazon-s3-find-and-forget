import { useEffect, useState } from "react";
import Alert from "@cloudscape-design/components/alert";
import Box from "@cloudscape-design/components/box";
import Button from "@cloudscape-design/components/button";
import Container from "@cloudscape-design/components/container";
import ContentLayout from "@cloudscape-design/components/content-layout";
import Header from "@cloudscape-design/components/header";
import Input from "@cloudscape-design/components/input";
import KeyValuePairs from "@cloudscape-design/components/key-value-pairs";
import SpaceBetween from "@cloudscape-design/components/space-between";
import Spinner from "@cloudscape-design/components/spinner";
import StatusIndicator from "@cloudscape-design/components/status-indicator";
import Table from "@cloudscape-design/components/table";

import EmptyState from "../EmptyState";
import JsonModal from "../JsonModal";

import {
  formatDateTime,
  formatErrorMessage,
  formatFileSize,
  isJobActive,
  isUndefined,
  jobStatusType,
  withDefault
} from "../../utils";

const COUNTDOWN_INTERVAL = 10;

/*
  In old versions the Deletion Queue was processed synchronously after job start.
  After moving to an asynchronous model, some fields were removed from the API.
  The UI allows to see details of jobs executed with both old and new versions.
*/
const syncQueueProcessing = job => !isUndefined(job.DeletionQueueItems);

const errorCount = x =>
  isUndefined(x) ? (
    "-"
  ) : (
    <StatusIndicator type={x === 0 ? "success" : "error"}>{x}</StatusIndicator>
  );

const seconds = x => `${(x / 1000).toFixed(0)}s`;
const bytes = x =>
  `${x.toFixed(0)} ${x > 0 ? "(" + formatFileSize(x) + ")" : ""}`;

const overview = job => [
  { label: "Job Id", value: job.Id },
  {
    label: "Status",
    value: (
      <StatusIndicator type={jobStatusType(job.JobStatus)}>
        {job.JobStatus}
      </StatusIndicator>
    )
  },
  {
    label: "Deletion Queue Size",
    value: isUndefined(job.DeletionQueueSize)
      ? syncQueueProcessing(job)
        ? job.DeletionQueueItems.length
        : "Unknown (Plan pending)"
      : job.DeletionQueueSize
  },
  { label: "Start Time", value: formatDateTime(job.JobStartTime) },
  { label: "Finish Time", value: formatDateTime(job.JobFinishTime) },
  {
    label: "Total Executed Query Count",
    value: isUndefined(job.GeneratedQueries)
      ? syncQueueProcessing(job)
        ? job.TotalQueryCount
        : "-"
      : `${job.TotalQueryCount}/${job.GeneratedQueries}`
  },
  {
    label: "Total Query Failed Count",
    value: errorCount(job.TotalQueryFailedCount)
  },
  {
    label: "Total Query Time",
    value: withDefault(job.TotalQueryTimeInMillis, seconds)
  },
  {
    label: "Total Query Scanned Bytes",
    value: withDefault(job.TotalQueryScannedInBytes, bytes)
  },
  {
    label: "Individual Query Time Average",
    value: !job.GeneratedQueries
      ? "-"
      : withDefault(job.TotalQueryTimeInMillis / job.GeneratedQueries, seconds)
  },
  {
    label: "Individual Query Scanned Bytes Average",
    value: !job.GeneratedQueries
      ? "-"
      : withDefault(job.TotalQueryScannedInBytes / job.GeneratedQueries, bytes)
  },
  {
    label: "Total Object Updated Count",
    value: withDefault(job.TotalObjectUpdatedCount)
  },
  {
    label: "Total Object Update Skipped Count",
    value: withDefault(job.TotalObjectUpdateSkippedCount)
  },
  {
    label: "Total Object Update Failed Count",
    value: errorCount(job.TotalObjectUpdateFailedCount)
  },
  {
    label: "Total Object Rollback Failed Count",
    value: errorCount(job.TotalObjectRollbackFailedCount)
  }
];

const settings = job => [
  { label: "Athena Concurrency Limit", value: job.AthenaConcurrencyLimit },
  { label: "Athena Query Max Retries", value: job.AthenaQueryMaxRetries },
  {
    label: "Query Execution Wait Duration (Seconds)",
    value: job.QueryExecutionWaitSeconds
  },
  {
    label: "Query Queue Wait Duration (Seconds)",
    value: job.QueryQueueWaitSeconds
  },
  { label: "Deletion Tasks Max Number", value: job.DeletionTasksMaxNumber },
  {
    label: "Forget Queue Wait Duration (Seconds)",
    value: job.ForgetQueueWaitSeconds
  },
  ...(job.Expires
    ? [{ label: "Job Details Expiration", value: formatDateTime(job.Expires) }]
    : [])
];

const DeletionJob = ({ gateway, jobId }) => {
  const [countDownLeft, setCountDownLeft] = useState(COUNTDOWN_INTERVAL);
  const [errorDetails, setErrorDetails] = useState(undefined);
  const [eventFilters, setEventFilters] = useState([]);
  const [eventNameFilter, setEventNameFilter] = useState("");
  const [eventsErrorDetails, setEventsErrorDetails] = useState(undefined);
  const [eventsLoading, setEventsLoading] = useState(true);
  const [exporting, setExporting] = useState(false);
  const [job, setJob] = useState(undefined);
  const [jobEvents, setJobEvents] = useState([]);
  const [nextStart, setNextStart] = useState(undefined);
  const [refreshCount, setRefreshCount] = useState(0);
  const [selectedEvent, setSelectedEvent] = useState(undefined);

  const withCountDown = job && isJobActive(job.JobStatus);

  const refreshJob = () => {
    setCountDownLeft(COUNTDOWN_INTERVAL);
    setRefreshCount(x => x + 1);
  };

  const loadEvents = async (watermark, filters) => {
    setEventsLoading(true);
    setEventsErrorDetails(undefined);
    try {
      const page = await gateway.getJobEvents(jobId, watermark, 20, filters);
      setJobEvents(events =>
        watermark ? events.concat(page.JobEvents) : page.JobEvents
      );
      setNextStart(page.NextStart);
    } catch (e) {
      setEventsErrorDetails(formatErrorMessage(e));
    } finally {
      setEventsLoading(false);
    }
  };

  useEffect(() => {
    if (!withCountDown) return;
    if (countDownLeft === 0) return refreshJob();
    const timer = setTimeout(() => setCountDownLeft(countDownLeft - 1), 1000);
    return () => clearTimeout(timer);
  }, [countDownLeft, withCountDown]);

  useEffect(() => {
    gateway
      .getJob(jobId)
      .then(jobDetails => {
        setJob(jobDetails);
        setErrorDetails(undefined);
      })
      .catch(e => setErrorDetails(formatErrorMessage(e)));
  }, [gateway, jobId, refreshCount]);

  useEffect(() => {
    loadEvents(undefined, eventFilters);
  }, [gateway, jobId, eventFilters]);

  const applyFilters = () => {
    setJobEvents([]);
    setNextStart(undefined);
    setEventFilters(
      eventNameFilter === ""
        ? []
        : [{ key: "EventName", value: eventNameFilter, operator: "=" }]
    );
  };

  const exportJob = async () => {
    setExporting(true);
    try {
      const exportData = {
        ...job,
        JobEvents: await gateway.getAllJobEvents(jobId)
      };
      const url = URL.createObjectURL(
        new Blob([JSON.stringify(exportData)], { type: "application/json" })
      );
      const link = document.createElement("a");
      link.href = url;
      link.download = `${jobId}.json`;
      link.click();
      URL.revokeObjectURL(url);
    } catch (e) {
      setErrorDetails(formatErrorMessage(e));
    } finally {
      setExporting(false);
    }
  };

  return (
    <ContentLayout
      header={
        <Header
          variant="h1"
          actions={
            withCountDown ? (
              <Button iconName="refresh" onClick={refreshJob}>
                Refreshing in {countDownLeft}s...
              </Button>
            ) : (
              <Button disabled={!job} loading={exporting} onClick={exportJob}>
                {exporting ? "Exporting..." : "Export to JSON"}
              </Button>
            )
          }
        >
          {jobId}
        </Header>
      }
    >
      <SpaceBetween size="l">
        {errorDetails && (
          <Alert type="error" header="An Error Occurred">
            {errorDetails}
          </Alert>
        )}
        {!job && !errorDetails && (
          <Box textAlign="center">
            <Spinner size="large" />
          </Box>
        )}
        {job && (
          <SpaceBetween size="l">
            <Container header={<Header variant="h2">Job Overview</Header>}>
              <KeyValuePairs columns={4} items={overview(job)} />
            </Container>
            <Container header={<Header variant="h2">Job Settings</Header>}>
              <KeyValuePairs columns={4} items={settings(job)} />
            </Container>
          </SpaceBetween>
        )}
        {eventsErrorDetails && (
          <Alert type="error" header="Unable to Load Events">
            {eventsErrorDetails}
          </Alert>
        )}
        <Table
          header={
            <Header variant="h2" counter={`(${jobEvents.length})`}>
              Job Events
            </Header>
          }
          filter={
            <form
              onSubmit={e => {
                e.preventDefault();
                applyFilters();
              }}
            >
              <SpaceBetween direction="horizontal" size="xs">
                <Input
                  type="search"
                  ariaLabel="Filter by event name"
                  placeholder="Filter by event name"
                  value={eventNameFilter}
                  onChange={({ detail }) => setEventNameFilter(detail.value)}
                />
                <Button disabled={eventsLoading}>Filter</Button>
              </SpaceBetween>
            </form>
          }
          items={jobEvents}
          trackBy="Sk"
          wrapLines
          loading={eventsLoading && jobEvents.length === 0}
          loadingText="Loading events"
          columnDefinitions={[
            {
              id: "name",
              header: "Event Name",
              cell: e => withDefault(e.EventName)
            },
            {
              id: "time",
              header: "Event Time",
              cell: e => formatDateTime(e.CreatedAt)
            },
            {
              id: "emitter",
              header: "Event Emitter",
              cell: e => withDefault(e.EmitterId)
            },
            {
              id: "view",
              header: "Details",
              cell: e => (
                <Button
                  variant="inline-link"
                  ariaLabel={`View Event ${e.Sk}`}
                  onClick={() => setSelectedEvent(e)}
                >
                  View Event
                </Button>
              )
            }
          ]}
          empty={<EmptyState title="No events have been received yet" />}
          footer={
            <Box textAlign="center">
              {eventsLoading ? (
                <Spinner />
              ) : nextStart || eventsErrorDetails ? (
                <Button onClick={() => loadEvents(nextStart, eventFilters)}>
                  {eventsErrorDetails ? "Retry" : "Load More"}
                </Button>
              ) : (
                "All events loaded"
              )}
            </Box>
          }
        />
      </SpaceBetween>
      <JsonModal
        object={selectedEvent}
        onHide={() => setSelectedEvent(undefined)}
        show={!!selectedEvent}
        title={selectedEvent && `Job Event: ${selectedEvent.Sk}`}
      />
    </ContentLayout>
  );
};

export default DeletionJob;
