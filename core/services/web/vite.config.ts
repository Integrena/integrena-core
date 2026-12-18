import path from 'node:path';
import tailwindcss from '@tailwindcss/vite';
import { TanStackRouterVite } from '@tanstack/router-plugin/vite';
import react from '@vitejs/plugin-react';
import { defineConfig, loadEnv } from 'vite';

export default defineConfig(({ command, mode }) => {
  const rootDir = path.resolve(__dirname, '../../../');
  const env = loadEnv(mode, rootDir, ['VITE_']);
  const proxyTarget = env.VITE_API_PROXY_TARGET || 'http://127.0.0.1:8000';

  return {
    envDir: rootDir,
    envPrefix: ['VITE_'],
    plugins: [
      TanStackRouterVite({
        target: 'react',
        autoCodeSplitting: true,
        routesDirectory: path.resolve(__dirname, './src/routes'),
        generatedRouteTree: path.resolve(__dirname, './src/routeTree.gen.ts'),
      }),
      react(),
      tailwindcss(),
    ],
    resolve: {
      alias: {
        '@': path.resolve(__dirname, './src'),
      },
    },
    server:
      command === 'serve'
        ? {
            port: 5173,
            proxy: {
              '/api': {
                target: proxyTarget,
                changeOrigin: true,
              },
              '/healthz': {
                target: proxyTarget,
                changeOrigin: true,
              },
              '/readyz': {
                target: proxyTarget,
                changeOrigin: true,
              },
            },
          }
        : undefined,
  };
});
