import { metro, patcher, toasts } from '@unbound-app/api';
import { settings } from '@unbound-app/settings';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function chunkArray<T>(items: T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    chunks.push(items.slice(i, i + size));
  }
  return chunks;
}

export function startBatchUpload() {
  const limitProps = ['MAX_UPLOAD_COUNT', 'MAX_ATTACHMENTS', 'MAX_FILE_UPLOAD_COUNT'];
  let lifted = false;

  for (const prop of limitProps) {
    const mod = metro.findByProps(prop);
    if (mod) {
      const desc = Object.getOwnPropertyDescriptor(mod, prop);
      if (!desc || desc.configurable !== false) {
        Object.defineProperty(mod, prop, {
          get: () => settings.maxSelection,
          configurable: true,
          enumerable: true,
        });
        lifted = true;
      }
    }
  }

  if (!lifted) {
    logger.warn('Attachment limit constant not found; picker cap may still apply.');
  }

  const Uploader =
    metro.findByProps('uploadFiles', 'cancel') ||
    metro.findByProps('uploadFiles') ||
    metro.findByProps('instantBatchUpload');

  if (!Uploader) {
    logger.warn('Batch upload skipped: Uploader module not found.');
    return;
  }

  const targetMethod = typeof Uploader.uploadFiles === 'function' ? 'uploadFiles' : 'instantBatchUpload';

  patcher.instead(Uploader, targetMethod, async ({ args, original }) => {
    const [payload, ...rest] = args;
    const uploads = payload?.uploads;
    const batchSize = Math.min(Math.max(settings.batchSize, 1), 10);

    if (!Array.isArray(uploads) || uploads.length <= batchSize) {
      return original(...args);
    }

    const batches = chunkArray(uploads, batchSize);

    toasts.info('BATCH_SENDING', {
      total: String(uploads.length),
      batches: String(batches.length),
    });

    for (let i = 0; i < batches.length; i++) {
      const batchPayload = {
        ...payload,
        uploads: batches[i],
        parsedMessage: i === 0 ? payload.parsedMessage : { content: '' },
      };

      await original(batchPayload, ...rest);

      if (i < batches.length - 1) {
        toasts.info('BATCH_PROGRESS', {
          current: String(i + 1),
          total: String(batches.length),
        });
        await sleep(settings.delayMs);
      }
    }

    toasts.success('BATCH_DONE', { total: String(uploads.length) });
  });
}
