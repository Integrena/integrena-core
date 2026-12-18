import { createFileRoute, useNavigate } from '@tanstack/react-router';
import React from 'react';
import { ExtractionDetailPage } from '../../../presentation/pages';

function ExtractionDetailRouteComponent(): React.JSX.Element {
  const { jobId } = Route.useParams();
  const navigate = useNavigate();
  return (
    <ExtractionDetailPage
      jobId={jobId}
      onBack={() => {
        void navigate({ to: '/extractions' });
      }}
    />
  );
}

export const Route = createFileRoute('/_cockpit/extractions/$jobId')({
  component: ExtractionDetailRouteComponent,
});
