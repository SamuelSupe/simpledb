import React, { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { useI18n } from '../i18n';

interface SplitPaneProps {
  direction: 'horizontal' | 'vertical';
  initialSize: number;
  minSize: number;
  maxSize: number;
  storageKey?: string;
  collapsed?: boolean;
  onDismiss?: () => void;
  first: React.ReactNode;
  second: React.ReactNode;
}

export const SplitPane: React.FC<SplitPaneProps> = ({
  direction,
  initialSize,
  minSize,
  maxSize,
  storageKey,
  collapsed = false,
  onDismiss,
  first,
  second,
}) => {
  const [size, setSize] = useState<number>(() => {
    if (storageKey) {
      try {
        const saved = Number(localStorage.getItem(storageKey));
        if (Number.isFinite(saved) && saved >= minSize && saved <= maxSize) return saved;
      } catch {
        // ignore
      }
    }
    return initialSize;
  });

  const containerRef = useRef<HTMLDivElement>(null);
  const { t } = useI18n();
  const isHorizontal = direction === 'horizontal';
  const [available, setAvailable] = useState(maxSize);
  useLayoutEffect(() => {
    const container = containerRef.current!;
    const observer = new ResizeObserver(([entry]) => {
      const { width, height } = entry.contentRect;
      const minSecondSize = isHorizontal ? 340 : 192;
      setAvailable((isHorizontal ? width : height) - minSecondSize - 1);
    });
    observer.observe(container);
    return () => observer.disconnect();
  }, [isHorizontal]);

  const lower = isHorizontal ? minSize : Math.min(minSize, Math.max(150, available));
  const upper = Math.max(lower, Math.min(maxSize, available));
  const clamp = (value: number) => Math.max(lower, Math.min(upper, value));
  const visibleSize = clamp(size);

  const resize = (event: React.PointerEvent<HTMLDivElement>) => {
    if (!event.currentTarget.hasPointerCapture(event.pointerId)) return;
    const rect = containerRef.current!.getBoundingClientRect();
    setSize(clamp(isHorizontal ? event.clientX - rect.left : event.clientY - rect.top));
  };

  const resizeByKey = (event: React.KeyboardEvent) => {
    const step = event.shiftKey ? 40 : 10;
    const decrease = isHorizontal ? 'ArrowLeft' : 'ArrowUp';
    const increase = isHorizontal ? 'ArrowRight' : 'ArrowDown';
    if (event.key === decrease) setSize(clamp(visibleSize - step));
    else if (event.key === increase) setSize(clamp(visibleSize + step));
    else if (event.key === 'Home') setSize(lower);
    else if (event.key === 'End') setSize(upper);
    else return;
    event.preventDefault();
  };

  useEffect(() => {
    if (!storageKey) return;
    try {
      localStorage.setItem(storageKey, String(Math.round(size)));
    } catch {
      // ignore
    }
  }, [size, storageKey]);

  return (
    <div
      ref={containerRef}
      className={`relative flex h-full w-full min-h-0 min-w-0 overflow-hidden ${isHorizontal ? 'flex-row' : 'flex-col'}`}
    >
      {!collapsed && (
        <>
          {isHorizontal && onDismiss && (
            <div aria-hidden="true" className="drawer-shade" onClick={onDismiss} />
          )}
          <div
            style={isHorizontal ? { width: onDismiss ? 320 : visibleSize, flexShrink: 0 } : { height: visibleSize, flexShrink: 0 }}
            className={isHorizontal ? 'sidebar-pane' : 'editor-split'}
          >
            {first}
          </div>
          <div
            role="separator"
            aria-label={t(isHorizontal ? 'resizeSidebar' : 'resizeEditor')}
            aria-orientation={isHorizontal ? 'vertical' : 'horizontal'}
            aria-valuemin={lower}
            aria-valuemax={upper}
            aria-valuenow={visibleSize}
            tabIndex={0}
            onPointerDown={(event) => {
              if (event.button === 0) event.currentTarget.setPointerCapture(event.pointerId);
            }}
            onPointerMove={resize}
            onKeyDown={resizeByKey}
            className={isHorizontal ? 'splitter split-col' : 'splitter split-row'}
          />
        </>
      )}
      <div inert={!!onDismiss && !collapsed} className="flex-1 min-h-0 min-w-0 overflow-hidden flex flex-col">
        {second}
      </div>
    </div>
  );
};
