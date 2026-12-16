import { useEffect, useState } from "react";
import { useCollection } from "@cloudscape-design/collection-hooks";
import Button from "@cloudscape-design/components/button";
import Header from "@cloudscape-design/components/header";
import Link from "@cloudscape-design/components/link";
import Pagination from "@cloudscape-design/components/pagination";
import SpaceBetween from "@cloudscape-design/components/space-between";
import StatusIndicator from "@cloudscape-design/components/status-indicator";
import Table from "@cloudscape-design/components/table";
import TextFilter from "@cloudscape-design/components/text-filter";

import EmptyState from "../EmptyState";
import StartDeletionJob from "../StartDeletionJob";

import {
  formatDateTime,
  formatErrorMessage,
  jobStatusType,
  withDefault
} from "../../utils";

const columnDefinitions = [
  {
    id: "id",
    header: "Job Id",
    cell: job => (
      <Link href={`#/jobs/${encodeURIComponent(job.Id)}`}>{job.Id}</Link>
    ),
    sortingField: "Id",
    isRowHeader: true
  },
  {
    id: "status",
    header: "Status",
    cell: job => (
      <StatusIndicator type={jobStatusType(job.JobStatus)}>
        {job.JobStatus}
      </StatusIndicator>
    ),
    sortingField: "JobStatus"
  },
  {
    id: "updates",
    header: "Updates",
    cell: job => withDefault(job.TotalObjectUpdatedCount),
    sortingField: "TotalObjectUpdatedCount"
  },
  {
    id: "startTime",
    header: "Start Time",
    cell: job => formatDateTime(job.JobStartTime),
    sortingField: "JobStartTime"
  },
  {
    id: "finishTime",
    header: "Finish Time",
    cell: job => formatDateTime(job.JobFinishTime),
    sortingField: "JobFinishTime"
  }
];

const DeletionJobs = ({ gateway, navigate, notify }) => {
  const [jobs, setJobs] = useState([]);
  const [loading, setLoading] = useState(true);
  const [refreshCount, setRefreshCount] = useState(0);

  const refreshJobs = () => {
    setLoading(true);
    setRefreshCount(x => x + 1);
  };

  useEffect(() => {
    gateway
      .getJobs()
      .then(result => setJobs(result.Jobs))
      .catch(e =>
        notify({
          type: "error",
          header: "An error happened",
          content: formatErrorMessage(e)
        })
      )
      .finally(() => setLoading(false));
  }, [gateway, refreshCount]);

  const startDeletionJob = (
    <StartDeletionJob
      gateway={gateway}
      goToJobDetails={jobId => navigate(`/jobs/${encodeURIComponent(jobId)}`)}
    />
  );

  const { items, actions, collectionProps, filterProps, paginationProps } =
    useCollection(jobs, {
      filtering: {
        empty: (
          <EmptyState
            title="The Deletion Jobs list is empty"
            subtitle="No items to display"
            action={startDeletionJob}
          />
        ),
        noMatch: (
          <EmptyState
            title="No matches"
            subtitle="No Deletion Jobs match the filter"
            action={
              <Button onClick={() => actions.setFiltering("")}>
                Clear filter
              </Button>
            }
          />
        )
      },
      pagination: { pageSize: 10 },
      sorting: {}
    });

  return (
    <Table
      {...collectionProps}
      variant="full-page"
      stickyHeader
      wrapLines
      items={items}
      columnDefinitions={columnDefinitions}
      trackBy="Id"
      loading={loading}
      loadingText="Loading Deletion Jobs"
      header={
        <Header
          variant="awsui-h1-sticky"
          counter={`(${jobs.length})`}
          actions={
            <SpaceBetween direction="horizontal" size="xs">
              <Button
                iconName="refresh"
                ariaLabel="Refresh"
                onClick={refreshJobs}
              />
              {startDeletionJob}
            </SpaceBetween>
          }
        >
          Deletion Jobs
        </Header>
      }
      filter={
        <TextFilter
          {...filterProps}
          filteringAriaLabel="Find Deletion Jobs"
          filteringPlaceholder="Find Deletion Jobs"
        />
      }
      pagination={<Pagination {...paginationProps} />}
    />
  );
};

export default DeletionJobs;
