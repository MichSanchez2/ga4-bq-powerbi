import React from 'react';
import { View, Text, StyleSheet } from 'react-native';
import { Card } from '@/components/ui/Card';
import { ProgressBar } from '@/components/ui/ProgressBar';
import { useTheme } from '@/hooks/useTheme';

interface DaySummaryProps {
  tasksDone: number;
  tasksTotal: number;
  habitsDone: number;
  habitsTotal: number;
}

export const DaySummary = ({ tasksDone, tasksTotal, habitsDone, habitsTotal }: DaySummaryProps) => {
  const { colors } = useTheme();
  const taskRate = tasksTotal > 0 ? Math.round((tasksDone / tasksTotal) * 100) : 0;
  const habitRate = habitsTotal > 0 ? Math.round((habitsDone / habitsTotal) * 100) : 0;

  return (
    <Card>
      <Text style={[styles.title, { color: colors.textSecondary }]}>Resumen del día</Text>
      <View style={styles.row}>
        <View style={styles.item}>
          <View style={styles.labelRow}>
            <Text style={[styles.label, { color: colors.text }]}>Tareas</Text>
            <Text style={[styles.count, { color: colors.textSecondary }]}>
              {tasksDone}/{tasksTotal}
            </Text>
          </View>
          <ProgressBar progress={taskRate} color={colors.primary} height={6} />
        </View>
        <View style={styles.divider} />
        <View style={styles.item}>
          <View style={styles.labelRow}>
            <Text style={[styles.label, { color: colors.text }]}>Hábitos</Text>
            <Text style={[styles.count, { color: colors.textSecondary }]}>
              {habitsDone}/{habitsTotal}
            </Text>
          </View>
          <ProgressBar progress={habitRate} color={colors.success} height={6} />
        </View>
      </View>
    </Card>
  );
};

const styles = StyleSheet.create({
  title: {
    fontSize: 11,
    fontWeight: '600',
    letterSpacing: 0.8,
    textTransform: 'uppercase',
    marginBottom: 12,
  },
  row: {
    flexDirection: 'row',
    gap: 0,
  },
  item: {
    flex: 1,
    gap: 8,
  },
  divider: {
    width: 1,
    marginHorizontal: 16,
    backgroundColor: 'transparent',
  },
  labelRow: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
  },
  label: {
    fontSize: 14,
    fontWeight: '500',
  },
  count: {
    fontSize: 12,
    fontWeight: '500',
  },
});
