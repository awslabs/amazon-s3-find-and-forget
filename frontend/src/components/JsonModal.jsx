import Box from "@cloudscape-design/components/box";
import Button from "@cloudscape-design/components/button";
import Modal from "@cloudscape-design/components/modal";

import JsonView from "./JsonView";

const JsonModal = ({ object, onHide, show, title }) => (
  <Modal
    visible={show}
    size="large"
    header={title}
    onDismiss={onHide}
    footer={
      <Box float="right">
        <Button onClick={onHide}>Close</Button>
      </Box>
    }
  >
    {show && <JsonView object={object} />}
  </Modal>
);

export default JsonModal;
