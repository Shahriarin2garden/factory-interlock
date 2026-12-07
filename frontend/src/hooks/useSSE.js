import { useEffect, useRef, useCallback } from 'react';
import { openSSE } from '../api';

export function useSSE(junctionId, onEvent, enabled = true) {
  const cbRef = useRef(onEvent);
  cbRef.current = onEvent;
  const esRef = useRef(null);

  useEffect(() => {
    if (!enabled || !junctionId) return;
    const es = openSSE(junctionId, (data) => cbRef.current(data), (err) => {
      console.warn('SSE error', err);
    });
    esRef.current = es;
    return () => { es.close(); esRef.current = null; };
  }, [junctionId, enabled]);

  const close = useCallback(() => {
    if (esRef.current) { esRef.current.close(); esRef.current = null; }
  }, []);

  return { close };
}
