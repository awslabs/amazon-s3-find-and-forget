import { useEffect, useState } from "react";
import { useCollection } from "@cloudscape-design/collection-hooks";
import Button from "@cloudscape-design/components/button";
import Header from "@cloudscape-design/components/header";
import Pagination from "@cloudscape-design/components/pagination";
import SpaceBetween from "@cloudscape-design/components/space-between";
import Table from "@cloudscape-design/components/table";
import TextFilter from "@cloudscape-design/components/text-filter";

import ConfirmModal from "../ConfirmModal";
import EmptyState from "../EmptyState";

import { formatDateTime, formatErrorMessage, isArray } from "../../utils";

const matchIdText = ({ MatchId }) =>
  isArray(MatchId)
    ? MatchId.map(m => `${m.Column}: ${m.Value}`).join(", ")
    : String(MatchId);

const dataMappersText = ({ DataMappers }) => (DataMappers || []).join(", ");

const MatchId = ({ matchId }) =>
  isArray(matchId)
    ? matchId.map((m, i) => (
        <span key={m.Column}>
          {i > 0 && ", "}
          {m.Column}: <b>{m.Value}</b>
        </span>
      ))
    : matchId;

const columnDefinitions = [
  {
    id: "matchId",
    header: "Match Id",
    cell: m => <MatchId matchId={m.MatchId} />,
    sortingComparator: (a, b) => matchIdText(a).localeCompare(matchIdText(b)),
    isRowHeader: true
  },
  { id: "type", header: "Type", cell: m => m.Type, sortingField: "Type" },
  {
    id: "createdAt",
    header: "Date Added",
    cell: m => formatDateTime(m.CreatedAt),
    sortingField: "CreatedAt"
  },
  {
    id: "dataMappers",
    header: "Data Mappers",
    cell: m => dataMappersText(m) || "*"
  }
];

const DeletionQueue = ({ gateway, navigate, notify }) => {
  const [deleteInProgress, setDeleteInProgress] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const [loading, setLoading] = useState(true);
  const [queue, setQueue] = useState([]);
  const [refreshCount, setRefreshCount] = useState(0);
  const [selectedItems, setSelectedItems] = useState([]);

  const selected = selectedItems[0];

  const notifyError = e =>
    notify({
      type: "error",
      header: "An error happened",
      content: formatErrorMessage(e)
    });

  const refreshQueue = () => {
    setSelectedItems([]);
    setLoading(true);
    setRefreshCount(x => x + 1);
  };

  const deleteQueueMatch = async () => {
    setDeleteInProgress(true);
    try {
      await gateway.deleteQueueMatches([
        { DeletionQueueItemId: selected.DeletionQueueItemId }
      ]);
      notify({
        type: "success",
        content: "Match removed from the Deletion Queue"
      });
      refreshQueue();
    } catch (e) {
      notifyError(e);
    } finally {
      setDeleteInProgress(false);
      setDeleting(false);
    }
  };

  useEffect(() => {
    gateway
      .getQueue()
      .then(result => setQueue(result.MatchIds))
      .catch(notifyError)
      .finally(() => setLoading(false));
  }, [gateway, refreshCount]);

  const addButton = (
    <Button variant="primary" onClick={() => navigate("/queue/new")}>
      Add Match to the Deletion Queue
    </Button>
  );

  const { items, actions, collectionProps, filterProps, paginationProps } =
    useCollection(queue, {
      filtering: {
        filteringFunction: (item, text) =>
          [matchIdText(item), item.Type, dataMappersText(item)].some(x =>
            x.toLowerCase().includes(text.toLowerCase())
          ),
        empty: (
          <EmptyState
            title="The Deletion Queue is empty"
            subtitle="No items to display"
            action={addButton}
          />
        ),
        noMatch: (
          <EmptyState
            title="No matches"
            subtitle="No items match the filter"
            action={
              <Button onClick={() => actions.setFiltering("")}>
                Clear filter
              </Button>
            }
          />
        )
      },
      pagination: { pageSize: 10 },
      sorting: { defaultState: { sortingColumn: columnDefinitions[0] } }
    });

  return (
    <>
      <Table
        {...collectionProps}
        variant="full-page"
        stickyHeader
        wrapLines
        items={items}
        columnDefinitions={columnDefinitions}
        trackBy="DeletionQueueItemId"
        selectionType="single"
        selectedItems={selectedItems}
        onSelectionChange={({ detail }) =>
          setSelectedItems(detail.selectedItems)
        }
        ariaLabels={{
          selectionGroupLabel: "Match selection",
          itemSelectionLabel: (_, m) => `Select ${matchIdText(m)}`
        }}
        loading={loading}
        loadingText="Loading the Deletion Queue"
        header={
          <Header
            variant="awsui-h1-sticky"
            counter={`(${queue.length})`}
            actions={
              <SpaceBetween direction="horizontal" size="xs">
                <Button
                  iconName="refresh"
                  ariaLabel="Refresh"
                  onClick={refreshQueue}
                />
                <Button disabled={!selected} onClick={() => setDeleting(true)}>
                  Remove
                </Button>
                {addButton}
              </SpaceBetween>
            }
          >
            Deletion Queue
          </Header>
        }
        filter={
          <TextFilter
            {...filterProps}
            filteringAriaLabel="Find matches"
            filteringPlaceholder="Find matches"
          />
        }
        pagination={<Pagination {...paginationProps} />}
      />
      {selected && (
        <ConfirmModal
          visible={deleting}
          header="Remove MatchId from the Deletion Queue"
          confirmLabel="Remove Match from the Deletion Queue"
          loading={deleteInProgress}
          onCancel={() => setDeleting(false)}
          onConfirm={deleteQueueMatch}
        >
          Are you sure you want to remove{" "}
          <i>
            <MatchId matchId={selected.MatchId} />
          </i>{" "}
          from the Deletion Queue?
        </ConfirmModal>
      )}
    </>
  );
};

export default DeletionQueue;
