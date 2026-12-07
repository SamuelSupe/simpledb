import React, { useCallback, useEffect, useRef, useState } from 'react';

interface SplitPaneProps {
  direction: 'horizontal' | 'vertical';
  initialSize: number;
  minSize: number;
  maxSize: number;
  storageKey?: string;
  collapsed?: boolean;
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
  const draggingRef = useRef(false);

  const onMouseDown = useCallback((e: React.MouseEvent) => {
    e.preventDefault();
    draggingRef.current = true;
    document.body.style.cursor = direction === 'horizontal' ? 'col-resize' : 'row-resize';
    document.body.style.userSelect = 'none';
  }, [direction]);

  useEffect(() => {
    const onMove = (e: MouseEvent) => {
      if (!draggingRef.current || !containerRef.current) return;
      const rect = containerRef.current.getBoundingClientRect();
      const raw = direction === 'horizontal' ? e.clientX - rect.left : e.clientY - rect.top;
      const limitMax = Math.min(
        maxSize,
        (direction === 'horizontal' ? rect.width : rect.height) - 160,
      );
      const clamped = Math.max(minSize, Math.min(limitMax, raw));
      setSize(clamped);
    };

    const onUp = () => {
      if (!draggingRef.current) return;
      draggingRef.current = false;
      document.body.style.cursor = '';
      document.body.style.userSelect = '';
    };

    window.addEventListener('mousemove', onMove);
    window.addEventListener('mouseup', onUp);
    return () => {
      window.removeEventListener('mousemove', onMove);
      window.removeEventListener('mouseup', onUp);
    };
  }, [direction, minSize, maxSize]);

  useEffect(() => {
    if (!storageKey) return;
    try {
      localStorage.setItem(storageKey, String(Math.round(size)));
    } catch {
      // ignore
    }
  }, [size, storageKey]);

  const isHorizontal = direction === 'horizontal';

  return (
    <div
      ref={containerRef}
      className={`flex h-full w-full min-h-0 min-w-0 overflow-hidden ${isHorizontal ? 'flex-row' : 'flex-col'}`}
    >
      {!collapsed && (
        <>
          <div
            style={isHorizontal ? { width: `${size}px`, flexShrink: 0 } : { height: `${size}px`, flexShrink: 0 }}
            className="min-h-0 min-w-0 overflow-hidden flex flex-col"
          >
            {first}
          </div>
          <div
            onMouseDown={onMouseDown}
            className={`group relative shrink-0 transition-colors ${
              isHorizontal
                ? 'w-[5px] cursor-col-resize hover:bg-[var(--accent-soft)]'
                : 'h-[5px] cursor-row-resize hover:bg-[var(--accent-soft)]'
            }`}
            style={{ backgroundColor: 'transparent' }}
          >
            <div
              className={`absolute transition-colors group-hover:bg-[var(--accent)] ${
                isHorizontal
                  ? 'inset-y-0 left-[2px] w-[1px]'
                  : 'inset-x-0 top-[2px] h-[1px]'
              }`}
              style={{ backgroundColor: 'var(--border-subtle)' }}
            />
          </div>
        </>
      )}
      <div className="flex-1 min-h-0 min-w-0 overflow-hidden flex flex-col">
        {second}
      </div>
    </div>
  );
};
