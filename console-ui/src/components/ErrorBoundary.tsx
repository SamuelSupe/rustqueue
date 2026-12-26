import { Button, InlineNotification, Tile } from '@carbon/react';
import { Component, type ReactNode } from 'react';
import { useI18n } from '../i18n';

interface Props {
  children: ReactNode;
}

interface State {
  error?: Error;
}

function ErrorFallback({ error, onReset }: { error: Error; onReset: () => void }) {
  const { t } = useI18n();
  return (
    <Tile className="panel">
      <InlineNotification
        kind="error"
        lowContrast
        hideCloseButton
        title={t('errorBoundary.title')}
        subtitle={error.message || t('common.error')}
      />
      <Button size="sm" kind="secondary" onClick={onReset}>{t('errorBoundary.retry')}</Button>
    </Tile>
  );
}

export class ErrorBoundary extends Component<Props, State> {
  override state: State = {};

  static getDerivedStateFromError(error: Error): State {
    return { error };
  }

  private reset = () => {
    this.setState({ error: undefined });
  };

  override render() {
    if (this.state.error) {
      return <ErrorFallback error={this.state.error} onReset={this.reset} />;
    }
    return this.props.children;
  }
}
