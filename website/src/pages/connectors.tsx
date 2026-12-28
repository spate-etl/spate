import React from 'react';

import Connectors from '../components/Connectors';
import SiteLayout from '../components/SiteLayout';

export default function ConnectorsPage(): React.JSX.Element {
  return (
    <SiteLayout title="Connectors" description="The sources, sinks, work queues and formats Spate connects to today, those planned for a release, and those open to proposals.">
      <Connectors />
    </SiteLayout>
  );
}
