import { Link, Stack } from 'expo-router';
import { View, Text, StyleSheet } from 'react-native';
import { useTheme } from '@/hooks/useTheme';

export default function NotFoundScreen() {
  const { colors } = useTheme();
  return (
    <>
      <Stack.Screen options={{ title: 'Página no encontrada' }} />
      <View style={[styles.container, { backgroundColor: colors.background }]}>
        <Text style={styles.emoji}>😶</Text>
        <Text style={[styles.title, { color: colors.text }]}>Esta pantalla no existe</Text>
        <Link href="/" style={{ marginTop: 16 }}>
          <Text style={[styles.link, { color: colors.primary }]}>Ir al inicio</Text>
        </Link>
      </View>
    </>
  );
}

const styles = StyleSheet.create({
  container: { flex: 1, alignItems: 'center', justifyContent: 'center', padding: 20 },
  emoji: { fontSize: 60, marginBottom: 16 },
  title: { fontSize: 18, fontWeight: '600' },
  link: { fontSize: 16, fontWeight: '500' },
});
