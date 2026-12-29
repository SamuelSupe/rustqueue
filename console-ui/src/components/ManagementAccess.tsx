import { Button, InlineNotification, Modal, TextInput } from '@carbon/react';
import { Locked, Unlocked } from '@carbon/icons-react';
import { useState } from 'react';
import type { ManagementStatus } from '../api/types';
import { useI18n } from '../i18n';

interface Props {
  status?: ManagementStatus;
  busy: boolean;
  error?: string;
  onUnlock: (confirmation: string, authToken?: string) => Promise<void>;
  onLock: () => Promise<void>;
}

export function ManagementAccess({ status, busy, error, onUnlock, onLock }: Props) {
  const { t, language } = useI18n();
  const [open, setOpen] = useState(false);
  const [confirmation, setConfirmation] = useState('');
  const [authToken, setAuthToken] = useState('');
  const seconds = status?.unlock_seconds ?? 1800;
  const wholeMinutes = seconds % 60 === 0;
  const unlockDuration = new Intl.NumberFormat(language, {
    style: 'unit', unit: wholeMinutes ? 'minute' : 'second', unitDisplay: 'long',
  }).format(wholeMinutes ? seconds / 60 : seconds);
  const expected = status?.confirmation || '';
  const authRequired = Boolean(status?.auth_required);
  const close = () => {
    setAuthToken('');
    setOpen(false);
  };
  const submit = async () => {
    try {
      await onUnlock(confirmation, authRequired ? authToken : undefined);
      setConfirmation('');
      setAuthToken('');
      setOpen(false);
    } catch {
      // Error feedback is already tracked via management error state.
    }
  };

  if (!status?.enabled) {
    return <InlineNotification className="management-notice" kind="info" lowContrast hideCloseButton title={t('management.readOnly')} subtitle={t('management.disabledHint')} />;
  }
  return (
    <>
      <div className={`management-access ${status.unlocked ? 'management-access--unlocked' : ''}`}>
        <div className="management-access__copy">
          {status.unlocked ? <Unlocked size={20} /> : <Locked size={20} />}
          <div>
            <strong>{t(status.unlocked ? 'management.unlocked' : 'management.locked')}</strong>
            <span>{status.unlocked && status.expires_at_ms ? `${t('management.expires')} ${new Date(status.expires_at_ms).toLocaleTimeString()}` : t('management.lockedHint').replace('{duration}', unlockDuration)}</span>
          </div>
        </div>
        {status.unlocked ? (
          <Button size="sm" kind="ghost" disabled={busy} onClick={() => void onLock().catch(() => {})}>{t('management.lock')}</Button>
        ) : (
          <Button size="sm" kind="primary" disabled={busy} onClick={() => setOpen(true)}>{t('management.unlock')}</Button>
        )}
      </div>
      {!open && error && <InlineNotification className="management-notice" kind="error" lowContrast hideCloseButton title={t('management.failed')} subtitle={error} />}
      <Modal
        open={open}
        modalHeading={t('management.unlockTitle')}
        primaryButtonText={t('management.unlock')}
        secondaryButtonText={t('action.cancel')}
        primaryButtonDisabled={busy || confirmation !== expected || (authRequired && !authToken)}
        onRequestClose={close}
        onRequestSubmit={() => void submit()}
      >
        <p className="modal-copy">{t('management.unlockHint')}</p>
        {open && error && <InlineNotification className="management-notice" kind="error" lowContrast hideCloseButton title={t('management.failed')} subtitle={error} />}
        <TextInput
          id="management-unlock-confirmation"
          labelText={t('management.typeScope')}
          helperText={expected}
          value={confirmation}
          autoComplete="off"
          onChange={(event) => setConfirmation(event.target.value)}
        />
        {authRequired && (
          <TextInput
            id="management-unlock-auth-token"
            type="password"
            labelText={t('management.authToken')}
            helperText={t('management.authTokenHint')}
            value={authToken}
            autoComplete="off"
            onChange={(event) => setAuthToken(event.target.value)}
          />
        )}
      </Modal>
    </>
  );
}
