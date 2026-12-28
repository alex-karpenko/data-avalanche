import { flushSync, mount, unmount } from 'svelte';
import { describe, expect, it } from 'vitest';
import Joints from './Joints.svelte';
import { joints } from './joints';

describe('a long name', () => {
  it('is split after each dot, underscore, slash and hyphen', () => {
    expect(joints('commerce_production.customer-orders/v2')).toEqual(['commerce_', 'production.', 'customer-', 'orders/', 'v2']);
    expect(joints('refunds')).toEqual(['refunds']);
    // A joint at the end leaves nothing after it to break to.
    expect(joints('shop/')).toEqual(['shop/']);
    expect(joints('')).toEqual(['']);
  });

  it('may break at its joints only, and reads and copies as written', () => {
    const target = document.createElement('div');
    const text = 'shop.commerce_production.order_items';
    const shown = mount(Joints, { target, props: { text } });
    flushSync();
    expect(target.textContent).toBe(text);
    expect(target.querySelectorAll('wbr').length).toBe(4);
    unmount(shown);
  });
});
