import { useCallback, useEffect, useRef, useState, type PointerEvent as ReactPointerEvent } from "react";

export interface DialogPosition {
  x: number;
  y: number;
}

export function useDraggableDialog(initialWidth: number, initialHeight: number) {
  const [position, setPosition] = useState<DialogPosition>(() => {
    const vw = typeof window !== "undefined" ? window.innerWidth : 1024;
    const vh = typeof window !== "undefined" ? window.innerHeight : 768;
    return {
      x: Math.max(12, Math.round((vw - initialWidth) / 2)),
      y: Math.max(16, Math.round((vh - initialHeight) / 2)),
    };
  });
  const [dragging, setDragging] = useState(false);
  const dragOriginRef = useRef<{
    pointerId: number;
    startClientX: number;
    startClientY: number;
    originX: number;
    originY: number;
  } | null>(null);

  const handleHeaderPointerDown = useCallback(
    (event: ReactPointerEvent<HTMLElement>) => {
      if (event.button !== 0) {
        return;
      }
      const target = event.target as HTMLElement | null;
      if (target !== null && target.closest("button, input, select, a") !== null) {
        return;
      }
      event.preventDefault();
      event.stopPropagation();
      dragOriginRef.current = {
        pointerId: event.pointerId,
        startClientX: event.clientX,
        startClientY: event.clientY,
        originX: position.x,
        originY: position.y,
      };
      setDragging(true);
    },
    [position.x, position.y],
  );

  useEffect(() => {
    if (!dragging) {
      return;
    }
    const handlePointerMove = (event: PointerEvent) => {
      const origin = dragOriginRef.current;
      if (origin === null || event.pointerId !== origin.pointerId) {
        return;
      }
      const vw = typeof window !== "undefined" ? window.innerWidth : 1024;
      const vh = typeof window !== "undefined" ? window.innerHeight : 768;
      const nextX = origin.originX + (event.clientX - origin.startClientX);
      const nextY = origin.originY + (event.clientY - origin.startClientY);
      setPosition({
        x: Math.max(8, Math.min(Math.max(8, vw - 120), nextX)),
        y: Math.max(8, Math.min(Math.max(8, vh - 80), nextY)),
      });
    };
    const handlePointerUp = (event: PointerEvent) => {
      if (dragOriginRef.current !== null && event.pointerId === dragOriginRef.current.pointerId) {
        dragOriginRef.current = null;
        setDragging(false);
      }
    };
    window.addEventListener("pointermove", handlePointerMove);
    window.addEventListener("pointerup", handlePointerUp);
    window.addEventListener("pointercancel", handlePointerUp);
    return () => {
      window.removeEventListener("pointermove", handlePointerMove);
      window.removeEventListener("pointerup", handlePointerUp);
      window.removeEventListener("pointercancel", handlePointerUp);
    };
  }, [dragging]);

  return {
    position,
    dragging,
    handleHeaderPointerDown,
  };
}
