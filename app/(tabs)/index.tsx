import React, { useEffect, useMemo } from 'react';
import {
  View,
  Text,
  ScrollView,
  StyleSheet,
  TouchableOpacity,
  RefreshControl,
} from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';
import { Ionicons } from '@expo/vector-icons';
import { useRouter } from 'expo-router';
import { useTaskStore } from '@/store/useTaskStore';
import { useHabitStore } from '@/store/useHabitStore';
import { useCalendarStore } from '@/store/useCalendarStore';
import { useTheme } from '@/hooks/useTheme';
import { useEmotionalEngine } from '@/hooks/useEmotionalEngine';
import { DayMessage } from '@/components/home/DayMessage';
import { DaySummary } from '@/components/home/DaySummary';
import { NextTask } from '@/components/home/NextTask';
import { NextEvent } from '@/components/home/NextEvent';
import { HabitsToday } from '@/components/home/HabitsToday';
import { SmartAlerts } from '@/components/home/SmartAlerts';
import { formatDate, greetingByTime, todayStr } from '@/utils/dateUtils';

export default function HomeScreen() {
  const { colors } = useTheme();
  const router = useRouter();
  const [refreshing, setRefreshing] = React.useState(false);

  const { tasks, load: loadTasks, completeTask } = useTaskStore();
  const { habits, load: loadHabits, toggleHabitToday, getHabitsForToday, isCompletedToday } = useHabitStore();
  const { events, load: loadEvents } = useCalendarStore();
  const { insight, dayMessage } = useEmotionalEngine();

  useEffect(() => {
    loadTasks();
    loadHabits();
    loadEvents();
  }, []);

  const onRefresh = async () => {
    setRefreshing(true);
    await Promise.all([loadTasks(), loadHabits(), loadEvents()]);
    setRefreshing(false);
  };

  const today = todayStr();

  const todayTasks = useMemo(() =>
    tasks.filter((t) => t.status !== 'completed' && t.dueDate === today)
      .sort((a, b) => {
        const order = { high: 0, medium: 1, low: 2 };
        return order[a.priority] - order[b.priority];
      }),
    [tasks, today]
  );

  const completedTodayCount = useMemo(() =>
    tasks.filter((t) => t.status === 'completed' && t.dueDate === today).length,
    [tasks, today]
  );

  const todayHabits = useMemo(() => getHabitsForToday(), [habits]);
  const completedHabitIds = useMemo(
    () => todayHabits.filter((h) => isCompletedToday(h.id)).map((h) => h.id),
    [todayHabits, habits]
  );

  const nextEvent = useMemo(() => {
    const now = new Date().toISOString();
    return events
      .filter((e) => e.startDate > now)
      .sort((a, b) => new Date(a.startDate).getTime() - new Date(b.startDate).getTime())[0];
  }, [events]);

  const nextTask = todayTasks[0];

  return (
    <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top']}>
      <ScrollView
        contentContainerStyle={styles.scroll}
        showsVerticalScrollIndicator={false}
        refreshControl={
          <RefreshControl
            refreshing={refreshing}
            onRefresh={onRefresh}
            tintColor={colors.primary}
          />
        }
      >
        {/* Header */}
        <View style={styles.header}>
          <View>
            <Text style={[styles.greeting, { color: colors.textSecondary }]}>
              {greetingByTime()}
            </Text>
            <Text style={[styles.date, { color: colors.text }]}>
              {formatDate(today)}
            </Text>
          </View>
          <TouchableOpacity
            style={[styles.settingsBtn, { backgroundColor: colors.surface }]}
            onPress={() => router.push('/(tabs)/more')}
          >
            <Ionicons name="settings-outline" size={20} color={colors.textSecondary} />
          </TouchableOpacity>
        </View>

        {/* Emotional message */}
        <DayMessage
          text={insight.emotionalState !== 'calm' && insight.emotionalState !== 'motivated'
            ? insight.message
            : dayMessage.text}
          subtext={dayMessage.subtext}
          emotionalState={insight.emotionalState}
        />

        {/* Day summary */}
        <View style={styles.section}>
          <DaySummary
            tasksDone={completedTodayCount}
            tasksTotal={completedTodayCount + todayTasks.length}
            habitsDone={completedHabitIds.length}
            habitsTotal={todayHabits.length}
          />
        </View>

        {/* Smart alerts */}
        {insight.alerts.length > 0 && (
          <View style={styles.section}>
            <SmartAlerts alerts={insight.alerts} />
          </View>
        )}

        {/* Next task */}
        {nextTask && (
          <View style={styles.section}>
            <NextTask
              task={nextTask}
              onComplete={() => completeTask(nextTask.id)}
              onPress={() => router.push('/(tabs)/tasks')}
            />
          </View>
        )}

        {/* Next event */}
        {nextEvent && (
          <View style={styles.section}>
            <NextEvent event={nextEvent} />
          </View>
        )}

        {/* Habits today */}
        {todayHabits.length > 0 && (
          <View style={styles.section}>
            <HabitsToday
              habits={todayHabits}
              completedIds={completedHabitIds}
              onToggle={toggleHabitToday}
            />
          </View>
        )}

        {/* Quick actions */}
        <View style={[styles.section, styles.quickActions]}>
          <Text style={[styles.sectionTitle, { color: colors.textSecondary }]}>Acceso rápido</Text>
          <View style={styles.actionsGrid}>
            {[
              { icon: 'add-circle-outline', label: 'Nueva tarea', route: '/(tabs)/tasks' },
              { icon: 'calendar-outline', label: 'Calendario', route: '/(tabs)/calendar' },
              { icon: 'repeat-outline', label: 'Hábitos', route: '/(tabs)/habits' },
              { icon: 'list-outline', label: 'Más', route: '/(tabs)/more' },
            ].map((item) => (
              <TouchableOpacity
                key={item.label}
                style={[styles.actionBtn, { backgroundColor: colors.surface, borderColor: colors.border }]}
                onPress={() => router.push(item.route as any)}
                activeOpacity={0.7}
              >
                <Ionicons name={item.icon as any} size={22} color={colors.primary} />
                <Text style={[styles.actionLabel, { color: colors.textSecondary }]}>
                  {item.label}
                </Text>
              </TouchableOpacity>
            ))}
          </View>
        </View>

        <View style={styles.bottomSpacer} />
      </ScrollView>
    </SafeAreaView>
  );
}

const styles = StyleSheet.create({
  safe: { flex: 1 },
  scroll: {
    paddingHorizontal: 20,
    paddingTop: 8,
  },
  header: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'flex-start',
    marginBottom: 20,
  },
  greeting: {
    fontSize: 14,
    fontWeight: '500',
    marginBottom: 2,
  },
  date: {
    fontSize: 22,
    fontWeight: '700',
    letterSpacing: -0.3,
  },
  settingsBtn: {
    width: 40,
    height: 40,
    borderRadius: 12,
    alignItems: 'center',
    justifyContent: 'center',
  },
  section: {
    marginTop: 12,
  },
  quickActions: {
    marginTop: 20,
  },
  sectionTitle: {
    fontSize: 11,
    fontWeight: '600',
    letterSpacing: 0.8,
    textTransform: 'uppercase',
    marginBottom: 10,
  },
  actionsGrid: {
    flexDirection: 'row',
    flexWrap: 'wrap',
    gap: 10,
  },
  actionBtn: {
    flex: 1,
    minWidth: '45%',
    alignItems: 'center',
    paddingVertical: 16,
    borderRadius: 14,
    borderWidth: 1,
    gap: 6,
  },
  actionLabel: {
    fontSize: 12,
    fontWeight: '500',
  },
  bottomSpacer: { height: 32 },
});
