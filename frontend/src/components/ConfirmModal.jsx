import Box from "@cloudscape-design/components/box";
import Button from "@cloudscape-design/components/button";
import Modal from "@cloudscape-design/components/modal";
import SpaceBetween from "@cloudscape-design/components/space-between";

const ConfirmModal = ({
  children,
  confirmLabel,
  header,
  loading,
  onCancel,
  onConfirm,
  visible
}) => (
  <Modal
    visible={visible}
    header={header}
    onDismiss={onCancel}
    footer={
      <Box float="right">
        <SpaceBetween direction="horizontal" size="xs">
          <Button variant="link" onClick={onCancel}>
            Cancel
          </Button>
          <Button variant="primary" loading={loading} onClick={onConfirm}>
            {confirmLabel}
          </Button>
        </SpaceBetween>
      </Box>
    }
  >
    {children}
  </Modal>
);

export default ConfirmModal;
