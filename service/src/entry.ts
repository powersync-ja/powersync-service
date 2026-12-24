#!/usr/bin/env node
import { startService } from './bootstrap.js';
import { DYNAMIC_MODULES } from './util/modules.js';

startService(DYNAMIC_MODULES);
