import { mount } from 'svelte';
import App from './App.svelte';
import './app.css';
import { followOtherTabs } from './lib/theme';

mount(App, { target: document.getElementById('app')! });
// A theme chosen in another tab is followed here.
followOtherTabs();
