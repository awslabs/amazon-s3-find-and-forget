import HelpPanel from "@cloudscape-design/components/help-panel";
import Icon from "@cloudscape-design/components/icon";
import Link from "@cloudscape-design/components/link";

import { docsUrl, repoUrl } from "../utils";

const links = {
  addDataMapper: {
    title: "Add a Data Mapper",
    url: docsUrl("USER_GUIDE.md#configuring-data-mappers")
  },
  addMatch: {
    title: "Add a Match to the Deletion Queue",
    url: docsUrl("USER_GUIDE.md#adding-to-the-deletion-queue")
  },
  startJob: {
    title: "Start a Deletion Job",
    url: docsUrl("USER_GUIDE.md#running-a-deletion-job")
  },
  troubleshooting: {
    title: "Troubleshooting",
    url: docsUrl("TROUBLESHOOTING.md")
  }
};

const Help = ({ children, learnMore, title }) => (
  <HelpPanel
    header={<h2>{title}</h2>}
    footer={
      <>
        <h3>
          Learn more <Icon name="external" />
        </h3>
        <ul>
          {learnMore.map(link => (
            <li key={link.title}>
              <Link external href={link.url}>
                {link.title}
              </Link>
            </li>
          ))}
        </ul>
      </>
    }
  >
    {children}
  </HelpPanel>
);

export const DashboardHelp = () => (
  <Help
    title="Dashboard"
    learnMore={[
      { title: "Getting Started", url: repoUrl("/") },
      { title: "Solution Architecture", url: docsUrl("ARCHITECTURE.md") },
      links.addDataMapper,
      links.addMatch,
      links.startJob,
      { title: "Github Repository", url: repoUrl("/") }
    ]}
  >
    <p>
      You can view key metrics about this deployment of the Amazon S3 Find and
      Forget solution. Choose <strong>Start a Deletion Job</strong> to execute a
      deletion job for the matches currently in the deletion queue.
    </p>
  </Help>
);

export const DataMappersHelp = () => (
  <Help
    title="Data Mappers"
    learnMore={[
      {
        title: "Working with Data Mappers",
        url: docsUrl("ARCHITECTURE.md#data-mappers")
      },
      links.addDataMapper,
      {
        title: "Setup and Test Data Access",
        url: docsUrl("USER_GUIDE.md#granting-access-to-data")
      },
      links.troubleshooting
    ]}
  >
    <p>
      You can view the Data Mappers currently configured in this Amazon S3 Find
      and Forget deployment. Data Mappers instruct the Amazon S3 Find and Forget
      solution how and where to search for items to be deleted. To configure a
      new Data Mapper, choose <strong>Create Data Mapper</strong>.
    </p>
    <p>
      After configuring a Data Mapper, you need to configure the relevant S3
      bucket policies to enable the solution to read and write the data in the
      location specified by the Data Mapper. To see the required policies,
      choose a Data Mapper from the list then choose{" "}
      <strong>Generate Access Policies</strong>.
    </p>
  </Help>
);

export const DeletionJobDetailsHelp = () => (
  <Help
    title="Deletion Job Details"
    learnMore={[
      {
        title: "Deletion Job Status Reference",
        url: docsUrl("USER_GUIDE.md#deletion-job-statuses")
      },
      {
        title: "Understanding Deletion Job Events",
        url: docsUrl("USER_GUIDE.md#deletion-job-event-types")
      },
      links.troubleshooting
    ]}
  >
    <p>
      You can view the current status and associated stats for the Deletion Job.
      Consult the{" "}
      <Link external href={docsUrl("USER_GUIDE.md#deletion-job-statuses")}>
        job status
      </Link>{" "}
      documentation for more information on possible job statuses and their
      meaning. You can use the Job Events list to see all the events that have
      occurred for the current job. To view the raw event data, choose{" "}
      <strong>View Event</strong> for a row in the Job Event list.
    </p>
    <p>
      If a job finishes with a status other than <strong>COMPLETED</strong>,
      troubleshoot and fix any problems before retrying the job.
    </p>
  </Help>
);

export const DeletionJobsHelp = () => (
  <Help
    title="Deletion Jobs"
    learnMore={[
      {
        title: "Deletion Job Architecture",
        url: docsUrl("ARCHITECTURE.md#deletion-job-workflow")
      },
      links.startJob,
      links.troubleshooting
    ]}
  >
    <p>
      A <strong>Deletion Job</strong> is an activity performed by Amazon S3 Find
      and Forget which queries your data in S3 defined by the Data Mappers and
      deletes rows containing any <strong>Match</strong> present in the Deletion
      Queue. To view the details of a job, choose the <strong>Job ID</strong>{" "}
      from the Deletion Job list.
    </p>
    <p>
      Only one deletion job can be running at any given time. Before you retry a
      failed job, be sure to troubleshoot and fix problems first.
    </p>
  </Help>
);

export const DeletionQueueHelp = () => (
  <Help
    title="Deletion Queue"
    learnMore={[
      {
        title: "Working with the Deletion Queue",
        url: docsUrl("ARCHITECTURE.md#deletion-queue")
      },
      links.addMatch,
      links.troubleshooting
    ]}
  >
    <p>
      You can view the current <strong>matches</strong> in the deletion queue. A
      match is a value you wish to search for, which identifies rows in your S3
      data lake to be deleted. For example, a match could be the ID of a
      specific customer.
    </p>
    <p>
      To add a new match to the deletion queue, choose{" "}
      <strong>Add Match to the Deletion Queue</strong>. To remove a Match from
      the Deletion Queue, choose the match from the list and then choose{" "}
      <strong>Remove</strong>. You cannot remove items from the Deletion Queue
      whilst there is a job in progress.
    </p>
  </Help>
);

export const NewDataMapperHelp = () => (
  <Help
    title="Create a Data Mapper"
    learnMore={[links.addDataMapper, links.troubleshooting]}
  >
    <p>
      Data mappers enable you to connect data hosted in S3 to the Amazon S3 Find
      and Forget solution.
    </p>
    <p>
      When creating a data mapper you need to choose a table in a supported{" "}
      <strong>data catalog provider</strong> which describes the location and
      structure of the data you want to connect to the solution. Currently,{" "}
      <strong>AWS Glue</strong> is the only supported data catalog provider. You
      must also choose a <strong>query executor</strong> which is the service
      the Amazon S3 Find and Forget solution will use to query the data.
      Currently, <strong>Amazon Athena</strong> is the only supported query
      executor. After selecting a query executor, you must choose the columns in
      which to search for matches. The columns for your data are defined in the
      data catalog table.
    </p>
    <p>
      After creating a data mapper, you must update the S3 Bucket Policy for the
      S3 Bucket referenced by the data mapper to grant read permission to the
      IAM role assumed by the query executor (e.g. Amazon Athena), and
      read/write permission to the IAM role used by AWS Fargate to perform any
      required deletions.
    </p>
    <p>
      The deletion task requires you to have provisioned the{" "}
      <strong>S3F2DataAccessRole</strong> in the account which owns the bucket
      referenced by the data mapper. For more information on how to provision
      this role, check the{" "}
      <Link
        external
        href={docsUrl("USER_GUIDE.md#provisioning-data-access-iam-roles")}
      >
        user guide
      </Link>
      .
    </p>
  </Help>
);

export const NewDeletionQueueMatchHelp = () => (
  <Help
    title="Add to the Deletion Queue"
    learnMore={[links.addMatch, links.troubleshooting]}
  >
    <p>
      Items in the Deletion Queue are known as <strong>matches</strong>. A match
      is used by Amazon S3 Find and Forget to identify rows in your data to
      delete. Once a job completes, the matches processed by the job will be
      removed from the queue automatically. If a job does not complete
      successfully, the matches will remain in the Deletion Queue.
    </p>
    <p>
      When adding a match to the Deletion Queue you must first enter the match
      value then choose the Data Mappers to use to search for the value. By
      default, Amazon S3 Find and Forget will search all data mappers. You
      cannot change the selected data mappers for a match already in the
      Deletion Queue. You must first delete the match from the queue then re-add
      it.
    </p>
    <p>
      Matches can be <strong>Simple</strong> or <strong>Composite</strong>.
    </p>
    <p>
      A <strong>Simple</strong> match is a value to be matched against any
      column identifier of one or more data mappers. For instance a value{" "}
      <i>12345</i> to be matched against the <i>customer_id</i> column of{" "}
      <i>DataMapperA</i> or the <i>admin_id</i> of <i>DataMapperB</i>.
    </p>
    <p>
      A <strong>Composite</strong> match consists of one or more values to be
      matched against specific column identifiers of a multi-column based data
      mapper. For instance a tuple <i>John</i> and <i>Doe</i> to be matched
      against the <i>first_name</i> and <i>last_name</i> columns of{" "}
      <i>DataMapperC</i>.
    </p>
  </Help>
);
