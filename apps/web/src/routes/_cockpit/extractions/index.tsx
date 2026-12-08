import { createFileRoute, useNavigate } from '@tanstack/react-router';
import React from 'react';
import { ExtractionsPage } from '../../../presentation/pages';

function ExtractionsRouteComponent(): React.JSX.Element {
  const navigate = useNavigate();
  return (
    <ExtractionsPage
      onOpenJob={(jobId) => {
        void navigate({
          to: '/extractions/$jobId',
          params: { jobId },
        });
      }}
    />
  );
}

export const Route = createFileRoute('/_cockpit/extractions/')({
  component: ExtractionsRouteComponent,
});
