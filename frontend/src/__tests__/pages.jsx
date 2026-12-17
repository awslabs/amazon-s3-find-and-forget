import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import createWrapper from "@cloudscape-design/components/test-utils/dom";

import Dashboard from "../components/pages/Dashboard";
import DataMappers from "../components/pages/DataMappers";
import DeletionJob from "../components/pages/DeletionJob";
import DeletionJobs from "../components/pages/DeletionJobs";
import DeletionQueue from "../components/pages/DeletionQueue";
import NewDataMapper from "../components/pages/NewDataMapper";
import NewDeletionQueueMatch from "../components/pages/NewDeletionQueueMatch";

const now = Math.floor(Date.now() / 1000);
const day = 24 * 60 * 60;
const roleArn = "arn:aws:iam::123456789012:role/S3F2DataAccessRole";
const serverError = {
  response: { status: 500, data: { Message: "Internal server error" } }
};

const dataMapper = (id, table, columns) => ({
  DataMapperId: id,
  Columns: columns,
  Format: "parquet",
  QueryExecutor: "athena",
  QueryExecutorParameters: {
    DataCatalogProvider: "glue",
    Database: "sales",
    Table: table
  },
  RoleArn: roleArn
});

const glueTable = (name, columns, partitionKeys = []) => ({
  DatabaseName: "sales",
  Name: name,
  PartitionKeys: partitionKeys.map(Name => ({ Name, Type: "string" })),
  StorageDescriptor: {
    Columns: columns.map(Name => ({ Name, Type: "string" })),
    Location: `s3://my-bucket/sales/${name}/`,
    SerdeInfo: {
      SerializationLibrary:
        "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
  }
});

const tables = [
  glueTable("customers", ["customer_id", "email"], ["year", "month"]),
  glueTable("orders", ["first_name", "last_name"])
];

const job = (id, status, extra) => ({
  Id: id,
  Sk: id,
  JobStatus: status,
  JobStartTime: now - 3 * day - 600,
  JobFinishTime: now - 3 * day,
  DeletionQueueSize: 4,
  GeneratedQueries: 12,
  TotalQueryCount: 12,
  TotalQueryFailedCount: 0,
  TotalQueryTimeInMillis: 48000,
  TotalQueryScannedInBytes: 1024,
  TotalObjectUpdatedCount: 37,
  TotalObjectUpdateSkippedCount: 0,
  TotalObjectUpdateFailedCount: 0,
  TotalObjectRollbackFailedCount: 0,
  AthenaConcurrencyLimit: 15,
  ...extra
});

const mockGateway = overrides => ({
  deleteDataMapper: vi.fn().mockResolvedValue(),
  deleteQueueMatches: vi.fn().mockResolvedValue(),
  enqueueComposite: vi.fn().mockResolvedValue(),
  enqueueSimple: vi.fn().mockResolvedValue(),
  getAccountId: vi.fn().mockResolvedValue({
    GetCallerIdentityResponse: {
      GetCallerIdentityResult: { Account: roleArn.split(":")[4] }
    }
  }),
  getAllJobEvents: vi.fn().mockResolvedValue([]),
  getDataMappers: vi.fn().mockResolvedValue({
    DataMappers: [
      dataMapper("Customers", "customers", ["customer_id"]),
      dataMapper("Legacy", "missing", ["id"]),
      dataMapper("Orders", "orders", ["first_name", "last_name"])
    ]
  }),
  getGlueDatabases: vi
    .fn()
    .mockResolvedValue({ DatabaseList: [{ Name: "sales" }] }),
  getGlueTable: vi.fn((_, name) => {
    const Table = tables.find(x => x.Name === name);
    return Table
      ? Promise.resolve({ Table })
      : Promise.reject({
          response: { data: { __type: "EntityNotFoundException" } }
        });
  }),
  getGlueTables: vi.fn().mockResolvedValue({ TableList: tables }),
  getJob: vi.fn().mockResolvedValue(job("job-1", "COMPLETED")),
  getJobEvents: vi.fn().mockResolvedValue({
    JobEvents: [
      {
        Id: "job-1",
        Sk: "1#1",
        EventName: "JobStarted",
        CreatedAt: now - 3 * day - 600,
        EmitterId: "StepFunctions",
        EventData: { Hello: "World" }
      }
    ]
  }),
  getJobs: vi.fn().mockResolvedValue({
    Jobs: [job("job-1", "COMPLETED"), job("job-0", "FIND_FAILED")]
  }),
  getLastJob: vi.fn().mockResolvedValue({ Jobs: [job("job-1", "COMPLETED")] }),
  getQueue: vi.fn().mockResolvedValue({
    MatchIds: [
      {
        DeletionQueueItemId: "q1",
        MatchId: "12345",
        Type: "Simple",
        CreatedAt: now - 5 * day - 600,
        DataMappers: []
      },
      {
        DeletionQueueItemId: "q2",
        MatchId: [
          { Column: "first_name", Value: "John" },
          { Column: "last_name", Value: "Doe" }
        ],
        Type: "Composite",
        CreatedAt: now - day,
        DataMappers: ["Orders"]
      }
    ]
  }),
  getSettings: vi
    .fn()
    .mockResolvedValue({ Settings: { AthenaConcurrencyLimit: 15 } }),
  processQueue: vi.fn().mockResolvedValue({ Id: "job-2" }),
  putDataMapper: vi.fn().mockResolvedValue(),
  ...overrides
});

const setup = (Page, overrides, props) => {
  const gateway = mockGateway(overrides);
  const navigate = vi.fn();
  const notify = vi.fn();
  render(
    <Page gateway={gateway} navigate={navigate} notify={notify} {...props} />
  );
  return { gateway, navigate, notify, user: userEvent.setup() };
};

const button = name => screen.getByRole("button", { name });

describe("Dashboard", () => {
  it("shows the metrics of the deployment", async () => {
    setup(Dashboard);

    expect(await screen.findByRole("link", { name: "2" })).toHaveAttribute(
      "href",
      "#/queue"
    );
    expect(screen.getByRole("link", { name: "5" })).toHaveAttribute(
      "href",
      "#/queue"
    );
    expect(screen.getByRole("link", { name: "3" })).toHaveAttribute(
      "href",
      "#/jobs"
    );
    expect(screen.getByText("0.0")).toBeInTheDocument();
  });

  it("shows n/a when there is no queue item and no job", async () => {
    setup(Dashboard, {
      getQueue: vi.fn().mockResolvedValue({ MatchIds: [] }),
      getLastJob: vi.fn().mockResolvedValue({ Jobs: [] })
    });

    expect(await screen.findByRole("link", { name: "0" })).toBeInTheDocument();
    expect(screen.getAllByRole("link", { name: "n/a" })).toHaveLength(2);
  });

  it("shows API errors", async () => {
    setup(Dashboard, { getQueue: vi.fn().mockRejectedValue(serverError) });

    expect(
      await screen.findByText("Internal server error")
    ).toBeInTheDocument();
  });
});

describe("DataMappers", () => {
  it("lists the data mappers with their location", async () => {
    setup(DataMappers);

    expect(
      await screen.findByText("s3://my-bucket/sales/customers/")
    ).toBeInTheDocument();
    expect(
      screen.getByText("Glue API Error: EntityNotFoundException")
    ).toBeInTheDocument();
    expect(screen.getByText("first_name, last_name")).toBeInTheDocument();
  });

  it("deletes the selected data mapper", async () => {
    const { gateway, notify, user } = setup(DataMappers);

    await user.click(
      await screen.findByRole("radio", { name: "Select Customers" })
    );
    await user.click(button("Delete"));
    await user.click(button("Delete Data Mapper"));

    expect(gateway.deleteDataMapper).toHaveBeenCalledWith("Customers");
    await waitFor(() =>
      expect(notify).toHaveBeenCalledWith({
        type: "success",
        content: "Data Mapper Customers deleted"
      })
    );
    expect(gateway.getDataMappers).toHaveBeenCalledTimes(2);
  });

  it("shows the access policies for the selected data mapper", async () => {
    const { user } = setup(DataMappers);

    await user.click(
      await screen.findByRole("radio", { name: "Select Customers" })
    );
    await user.click(button("Generate Access Policies"));

    const policies = screen.getAllByText(/"Sid": "AllowS3F2Read"/);
    expect(policies[0]).toHaveTextContent(
      "arn:aws:iam::123456789012:role/S3F2-AthenaExecutionRole"
    );
    expect(policies[0]).toHaveTextContent(roleArn);
    expect(policies[0]).toHaveTextContent(
      "arn:aws:s3:::my-bucket/sales/customers/*"
    );
  });

  it("filters on the values displayed in the table", async () => {
    const { user } = setup(DataMappers);
    await screen.findByText("s3://my-bucket/sales/customers/");
    const filter = screen.getByPlaceholderText("Find Data Mappers");

    await user.type(filter, "my-bucket/sales/orders");
    expect(screen.getByText("Orders")).toBeInTheDocument();
    expect(screen.queryByText("Customers")).not.toBeInTheDocument();

    await user.clear(filter);
    await user.type(filter, "customer_id");
    expect(screen.getByText("Customers")).toBeInTheDocument();
    expect(screen.queryByText("Orders")).not.toBeInTheDocument();

    await user.clear(filter);
    await user.type(filter, "sales/missing");
    expect(screen.getByText("Legacy")).toBeInTheDocument();
    expect(screen.queryByText("Customers")).not.toBeInTheDocument();
  });

  it("drops the selection when the filter hides the selected data mapper", async () => {
    const { user } = setup(DataMappers);

    await user.click(
      await screen.findByRole("radio", { name: "Select Customers" })
    );
    expect(button("Delete")).toBeEnabled();

    await user.type(screen.getByPlaceholderText("Find Data Mappers"), "legacy");

    expect(button("Delete")).toBeDisabled();
    expect(button("Generate Access Policies")).toBeDisabled();
    expect(
      screen.getByRole("radio", { name: "Select Legacy" })
    ).not.toBeChecked();
  });

  it("notifies API errors", async () => {
    const { notify } = setup(DataMappers, {
      getDataMappers: vi.fn().mockRejectedValue(serverError)
    });

    await waitFor(() =>
      expect(notify).toHaveBeenCalledWith(
        expect.objectContaining({
          type: "error",
          content: "Internal server error"
        })
      )
    );
    expect(await screen.findByText("No Data Mappers")).toBeInTheDocument();
  });
});

describe("DeletionQueue", () => {
  it("lists simple and composite matches", async () => {
    setup(DeletionQueue);

    expect(await screen.findByText("12345")).toBeInTheDocument();
    expect(screen.getByText("*")).toBeInTheDocument();
    expect(screen.getByText("John").closest("th")).toHaveTextContent(
      "first_name: John, last_name: Doe"
    );
    expect(screen.getByText("Orders")).toBeInTheDocument();
  });

  it("filters the matches", async () => {
    const { user } = setup(DeletionQueue);
    await screen.findByText("12345");

    await user.type(screen.getByPlaceholderText("Find matches"), "doe");

    expect(screen.queryByText("12345")).not.toBeInTheDocument();
    expect(screen.getByText("John")).toBeInTheDocument();
  });

  it("drops the selection when the filter hides the selected match", async () => {
    const { user } = setup(DeletionQueue);
    await screen.findByText("12345");

    await user.click(screen.getByRole("radio", { name: "Select 12345" }));
    expect(button("Remove")).toBeEnabled();

    await user.type(screen.getByPlaceholderText("Find matches"), "doe");

    expect(button("Remove")).toBeDisabled();
    expect(screen.getByRole("radio")).not.toBeChecked();
  });

  it("removes the selected match", async () => {
    const { gateway, notify, user } = setup(DeletionQueue);
    await screen.findByText("12345");

    await user.click(screen.getAllByRole("radio")[0]);
    await user.click(button("Remove"));
    await user.click(button("Remove Match from the Deletion Queue"));

    expect(gateway.deleteQueueMatches).toHaveBeenCalledWith([
      { DeletionQueueItemId: "q1" }
    ]);
    await waitFor(() =>
      expect(notify).toHaveBeenCalledWith({
        type: "success",
        content: "Match removed from the Deletion Queue"
      })
    );
  });

  it("notifies the errors when removing a match", async () => {
    const { notify, user } = setup(DeletionQueue, {
      deleteQueueMatches: vi.fn().mockRejectedValue({
        response: { status: 400, data: { Message: "Job in progress" } }
      })
    });
    await screen.findByText("12345");

    await user.click(screen.getAllByRole("radio")[0]);
    await user.click(button("Remove"));
    await user.click(button("Remove Match from the Deletion Queue"));

    await waitFor(() =>
      expect(notify).toHaveBeenCalledWith(
        expect.objectContaining({ type: "error", content: "Job in progress" })
      )
    );
  });
});

describe("DeletionJobs", () => {
  it("lists the jobs", async () => {
    setup(DeletionJobs);

    expect(await screen.findByRole("link", { name: "job-1" })).toHaveAttribute(
      "href",
      "#/jobs/job-1"
    );
    expect(screen.getByText("COMPLETED")).toBeInTheDocument();
    expect(screen.getByText("FIND_FAILED")).toBeInTheDocument();
  });

  it("starts a deletion job", async () => {
    const { gateway, navigate, user } = setup(DeletionJobs);
    await screen.findByRole("link", { name: "job-1" });

    await user.click(
      screen.getAllByRole("button", { name: "Start a Deletion Job" })[0]
    );
    expect(
      await screen.findByText("Athena Concurrency Limit")
    ).toBeInTheDocument();
    await user.click(
      screen.getAllByRole("button", { name: "Start a Deletion Job" })[1]
    );

    expect(gateway.processQueue).toHaveBeenCalledTimes(1);
    await waitFor(() => expect(navigate).toHaveBeenCalledWith("/jobs/job-2"));
  });

  it("shows the errors when starting a deletion job", async () => {
    const { navigate, user } = setup(DeletionJobs, {
      processQueue: vi.fn().mockRejectedValue(serverError)
    });
    await screen.findByRole("link", { name: "job-1" });

    await user.click(
      screen.getAllByRole("button", { name: "Start a Deletion Job" })[0]
    );
    await screen.findByText("Athena Concurrency Limit");
    await user.click(
      screen.getAllByRole("button", { name: "Start a Deletion Job" })[1]
    );

    expect(
      await screen.findByText("Internal server error")
    ).toBeInTheDocument();
    expect(navigate).not.toHaveBeenCalled();
  });
});

describe("DeletionJob", () => {
  it("shows the details and the events of a job", async () => {
    const { gateway, user } = setup(DeletionJob, {}, { jobId: "job-1" });

    expect(await screen.findByText("COMPLETED")).toBeInTheDocument();
    expect(screen.getByText("12/12")).toBeInTheDocument();
    expect(screen.getByText("48s")).toBeInTheDocument();
    expect(screen.getByText("1024 (1.0 KB)")).toBeInTheDocument();
    expect(gateway.getJob).toHaveBeenCalledWith("job-1");
    expect(gateway.getJobEvents).toHaveBeenCalledWith(
      "job-1",
      undefined,
      20,
      []
    );

    await user.click(await screen.findByRole("button", { name: /View Event/ }));
    expect(screen.getByText(/"Hello": "World"/)).toBeInTheDocument();
  });

  it("filters the events by name", async () => {
    const { gateway, user } = setup(DeletionJob, {}, { jobId: "job-1" });
    await screen.findByText("JobStarted");

    await user.type(screen.getByPlaceholderText("Filter by event name"), "Q");
    await user.click(button("Filter"));

    await waitFor(() =>
      expect(gateway.getJobEvents).toHaveBeenLastCalledWith(
        "job-1",
        undefined,
        20,
        [{ key: "EventName", value: "Q", operator: "=" }]
      )
    );
  });

  it("restarts from the first page when a filtered request fails", async () => {
    const getJobEvents = vi
      .fn()
      .mockResolvedValueOnce({
        JobEvents: [{ Id: "job-1", Sk: "1#1", EventName: "JobStarted" }],
        NextStart: "1#1"
      })
      .mockRejectedValueOnce(serverError)
      .mockResolvedValue({
        JobEvents: [{ Id: "job-1", Sk: "9#1", EventName: "QuerySucceeded" }]
      });
    const { user } = setup(DeletionJob, { getJobEvents }, { jobId: "job-1" });
    const filters = [
      { key: "EventName", value: "QuerySucceeded", operator: "=" }
    ];
    expect(
      await screen.findByRole("button", { name: "Load More" })
    ).toBeInTheDocument();

    await user.type(
      screen.getByPlaceholderText("Filter by event name"),
      "QuerySucceeded"
    );
    await user.click(button("Filter"));

    expect(
      await screen.findByText("Unable to Load Events")
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Load More" })
    ).not.toBeInTheDocument();

    await user.click(button("Retry"));

    expect(await screen.findByText("QuerySucceeded")).toBeInTheDocument();
    expect(getJobEvents).toHaveBeenLastCalledWith(
      "job-1",
      undefined,
      20,
      filters
    );
    expect(screen.getByText("All events loaded")).toBeInTheDocument();
  });

  it("shows the countdown for a running job", async () => {
    setup(
      DeletionJob,
      { getJob: vi.fn().mockResolvedValue(job("job-1", "RUNNING")) },
      { jobId: "job-1" }
    );

    expect(
      await screen.findByRole("button", { name: /Refreshing in \d+s/ })
    ).toBeInTheDocument();
  });

  it("shows an error when the job cannot be loaded", async () => {
    setup(
      DeletionJob,
      {
        getJob: vi.fn().mockRejectedValue({
          response: { status: 404, data: { Message: "Job not found" } }
        })
      },
      { jobId: "nope" }
    );

    expect(await screen.findByText("Job not found")).toBeInTheDocument();
  });
});

describe("NewDataMapper", () => {
  const selectOption = (index, value) => {
    const select = createWrapper().findAllSelects()[index];
    select.openDropdown();
    select.selectOptionByValue(value);
  };

  it("validates the form", async () => {
    const { gateway, user } = setup(NewDataMapper);

    await screen.findByLabelText("Data Mapper Name");

    await user.click(button("Create Data Mapper"));

    expect(
      screen.getByText(
        "Enter a name that contains only alphanumeric characters"
      )
    ).toBeInTheDocument();
    expect(screen.getAllByText("Select a Glue Database")).not.toHaveLength(0);
    expect(
      screen.getByText("Enter the ARN of an IAM Role named S3F2DataAccessRole")
    ).toBeInTheDocument();
    expect(gateway.putDataMapper).not.toHaveBeenCalled();
  });

  it("creates a data mapper", async () => {
    const { gateway, user } = setup(NewDataMapper);
    await screen.findByLabelText("Data Mapper Name");

    await user.type(screen.getByLabelText("Data Mapper Name"), "NewMapper");
    selectOption(0, "sales");
    selectOption(1, "customers");
    await user.click(screen.getByLabelText("customer_id (string)"));
    await user.click(screen.getByLabelText("month"));
    await user.type(screen.getByLabelText("AWS IAM Role ARN"), roleArn);
    await user.click(
      screen.getByLabelText(
        "Ignore object not found exceptions during deletion"
      )
    );
    await user.click(button("Create Data Mapper"));

    expect(
      await screen.findByText("Data Mapper successfully created")
    ).toBeInTheDocument();
    expect(gateway.putDataMapper).toHaveBeenCalledWith(
      "NewMapper",
      "sales",
      "customers",
      ["customer_id"],
      ["year"],
      roleArn,
      true,
      true,
      "parquet"
    );
  });

  it("refuses a name that is already in use", async () => {
    const { gateway, user } = setup(NewDataMapper);
    await screen.findByLabelText("Data Mapper Name");

    await user.type(screen.getByLabelText("Data Mapper Name"), "Customers");
    await user.click(button("Create Data Mapper"));

    expect(
      screen.getByText("A data mapper with this name already exists")
    ).toBeInTheDocument();
    expect(gateway.putDataMapper).not.toHaveBeenCalled();
  });

  it("keeps the form when the API fails", async () => {
    const { user } = setup(NewDataMapper, {
      putDataMapper: vi.fn().mockRejectedValue(serverError)
    });
    await screen.findByLabelText("Data Mapper Name");

    await user.type(screen.getByLabelText("Data Mapper Name"), "NewMapper");
    selectOption(0, "sales");
    selectOption(1, "orders");
    await user.click(screen.getByLabelText("first_name (string)"));
    await user.type(screen.getByLabelText("AWS IAM Role ARN"), roleArn);
    await user.click(button("Create Data Mapper"));

    expect(
      await screen.findByText("Internal server error")
    ).toBeInTheDocument();
    expect(screen.getByLabelText("Data Mapper Name")).toHaveValue("NewMapper");
  });
});

describe("NewDeletionQueueMatch", () => {
  it("adds a simple match for all the data mappers", async () => {
    const { gateway, navigate, notify, user } = setup(NewDeletionQueueMatch);

    await user.type(await screen.findByLabelText("Match"), "12345");
    await user.click(button("Add Item to the Deletion Queue"));

    await waitFor(() => expect(navigate).toHaveBeenCalledWith("/queue"));
    expect(gateway.enqueueSimple).toHaveBeenCalledWith("12345", undefined);
    expect(notify).toHaveBeenCalledWith(
      { type: "success", content: "Match added to the Deletion Queue" },
      "/queue"
    );
  });

  it("adds a simple match for the selected data mappers", async () => {
    const { gateway, user } = setup(NewDeletionQueueMatch);

    await user.type(await screen.findByLabelText("Match"), "12345");
    await user.click(screen.getByLabelText(/Select your Data Mappers/));
    await user.click(button("Add Item to the Deletion Queue"));
    expect(
      screen.getByText("Select at least one Data Mapper")
    ).toBeInTheDocument();
    expect(gateway.enqueueSimple).not.toHaveBeenCalled();

    await user.click(screen.getByLabelText("Customers"));
    await user.click(screen.getByLabelText("Orders"));
    await user.click(button("Add Item to the Deletion Queue"));

    await waitFor(() =>
      expect(gateway.enqueueSimple).toHaveBeenCalledWith("12345", [
        "Customers",
        "Orders"
      ])
    );
  });

  it("adds a composite match", async () => {
    const { gateway, user } = setup(NewDeletionQueueMatch);

    await user.click(await screen.findByLabelText(/Composite/));
    await user.click(screen.getByLabelText("Orders"));
    await user.click(screen.getByLabelText("first_name"));
    await user.type(screen.getByLabelText("Value for first_name"), "John");
    await user.click(button("Add Item to the Deletion Queue"));

    await waitFor(() =>
      expect(gateway.enqueueComposite).toHaveBeenCalledWith(
        { first_name: "John" },
        "Orders"
      )
    );
  });

  it("keeps the form when the API fails", async () => {
    const { navigate, user } = setup(NewDeletionQueueMatch, {
      enqueueSimple: vi.fn().mockRejectedValue(serverError)
    });

    await user.type(await screen.findByLabelText("Match"), "12345");
    await user.click(button("Add Item to the Deletion Queue"));

    expect(
      await screen.findByText("Internal server error")
    ).toBeInTheDocument();
    expect(screen.getByLabelText("Match")).toHaveValue("12345");
    expect(navigate).not.toHaveBeenCalled();
  });
});
