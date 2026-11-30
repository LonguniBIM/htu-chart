import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { createPortal } from "react-dom";

export type AnchoredPopoverPlacement =
  | "bottom-start"
  | "bottom-end"
  | "top-start"
  | "top-end";

export interface AnchoredPortalPopoverProps {
  open: boolean;
  anchorEl: HTMLElement | null;
  onClose: () => void;
  placement?: AnchoredPopoverPlacement | undefined;
  offset?: number | undefined;
  className?: string | undefined;
  role?: string | undefined;
  ariaLabel?: string | undefined;
  children: ReactNode;
}

const VIEWPORT_PADDING = 8;

function stopEventPropagation(event: { stopPropagation: () => void }): void {
  event.stopPropagation();
}

export function AnchoredPortalPopover({
  open,
  anchorEl,
  onClose,
  placement = "bottom-start",
  offset = 6,
  className,
  role = "dialog",
  ariaLabel,
  children,
}: AnchoredPortalPopoverProps) {
  const popoverRef = useRef<HTMLDivElement | null>(null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;

  const [pos, setPos] = useState<{ top: number; left: number }>({
    top: VIEWPORT_PADDING,
    left: VIEWPORT_PADDING,
  });

  useLayoutEffect(() => {
    if (!open || anchorEl === null) {
      return;
    }

    const updatePosition = () => {
      const pop = popoverRef.current;
      if (pop === null) {
        return;
      }
      const anchorRect = anchorEl.getBoundingClientRect();
      const popRect = pop.getBoundingClientRect();
      const vw = typeof window !== "undefined" ? window.innerWidth : 1280;
      const vh = typeof window !== "undefined" ? window.innerHeight : 720;

      const spaceBelow = vh - anchorRect.bottom - offset - VIEWPORT_PADDING;
      const spaceAbove = anchorRect.top - offset - VIEWPORT_PADDING;
      const preferTop = placement.startsWith("top-");

      let useTop = preferTop;
      if (!preferTop && popRect.height > spaceBelow && spaceAbove > spaceBelow) {
        useTop = true;
      } else if (preferTop && popRect.height > spaceAbove && spaceBelow > spaceAbove) {
        useTop = false;
      }

      const rawTop = useTop
        ? anchorRect.top - popRect.height - offset
        : anchorRect.bottom + offset;
      const rawLeft = placement.endsWith("-end")
        ? anchorRect.right - popRect.width
        : anchorRect.left;

      const maxLeft = Math.max(VIEWPORT_PADDING, vw - popRect.width - VIEWPORT_PADDING);
      const maxTop = Math.max(VIEWPORT_PADDING, vh - popRect.height - VIEWPORT_PADDING);
      const nextLeft = Math.max(VIEWPORT_PADDING, Math.min(rawLeft, maxLeft));
      const nextTop = Math.max(VIEWPORT_PADDING, Math.min(rawTop, maxTop));

      setPos((prev) =>
        prev.top === nextTop && prev.left === nextLeft
          ? prev
          : { top: nextTop, left: nextLeft },
      );
    };

    updatePosition();
    window.addEventListener("resize", updatePosition);
    window.addEventListener("scroll", updatePosition, true);
    return () => {
      window.removeEventListener("resize", updatePosition);
      window.removeEventListener("scroll", updatePosition, true);
    };
  }, [open, anchorEl, placement, offset]);

  useEffect(() => {
    if (!open) {
      return;
    }

    const handleOutsidePointer = (event: Event) => {
      const target = event.target;
      if (!(target instanceof Node)) {
        return;
      }
      if (popoverRef.current?.contains(target)) {
        return;
      }
      if (anchorEl?.contains(target)) {
        return;
      }
      onCloseRef.current();
    };

    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        event.stopPropagation();
        onCloseRef.current();
      }
    };

    window.addEventListener("pointerdown", handleOutsidePointer, true);
    window.addEventListener("mousedown", handleOutsidePointer, true);
    window.addEventListener("keydown", handleKeyDown, true);
    return () => {
      window.removeEventListener("pointerdown", handleOutsidePointer, true);
      window.removeEventListener("mousedown", handleOutsidePointer, true);
      window.removeEventListener("keydown", handleKeyDown, true);
    };
  }, [open, anchorEl]);

  if (!open) {
    return null;
  }

  const combinedClassName = className
    ? `anchored-portal-popover ${className}`
    : "anchored-portal-popover";

  const node = (
    <div
      ref={popoverRef}
      className={combinedClassName}
      role={role}
      {...(ariaLabel !== undefined ? { "aria-label": ariaLabel } : {})}
      style={{
        position: "fixed",
        top: `${pos.top}px`,
        left: `${pos.left}px`,
        zIndex: 1200,
      }}
      onPointerDown={stopEventPropagation}
      onMouseDown={stopEventPropagation}
    >
      {children}
    </div>
  );

  return typeof document !== "undefined" ? createPortal(node, document.body) : node;
}
