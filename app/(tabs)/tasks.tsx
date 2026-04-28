import React, { useEffect, useState, useMemo } from 'react';
import {
  View,
  Text,
  ScrollView,
  TouchableOpacity,
  StyleSheet,
  Modal,
  TextInput,
} from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';
import { Ionicons } from '@expo/vector-icons';
import { useTaskStore } from '@/store/useTaskStore';
import { useTheme } from '@/hooks/useTheme';
import { TaskItem } from '@/components/tasks/TaskItem';
import { TaskModal } from '@/components/tasks/TaskModal';
import { EmptyState } from '@/components/ui/EmptyState';
import { Button } from '@/components/ui/Button';
import type { Task, Priority } from '@/types';

type FilterTab = 'all' | 'today' | 'pending' | 'completed';

const FILTER_LABELS: Record<FilterTab, string> = {
  all: 'Todas',
  today: 'Hoy',
  pending: 'Pendientes',
  completed: 'Completadas',
};

export default function TasksScreen() {
  const { colors } = useTheme();
  const { tasks, load, addTask, updateTask, deleteTask, completeTask } = useTaskStore();
  const [filter, setFilter] = useState<FilterTab>('all');
  const [search, setSearch] = useState('');
  const [modalVisible, setModalVisible] = useState(false);
  const [detailTask, setDetailTask] = useState<Task | undefined>();
  const [showDetail, setShowDetail] = useState(false);

  useEffect(() => { load(); }, []);

  const today = new Date().toISOString().split('T')[0];

  const filtered = useMemo(() => {
    let list = [...tasks];
    if (filter === 'today') list = list.filter((t) => t.dueDate === today);
    else if (filter === 'pending') list = list.filter((t) => t.status !== 'completed');
    else if (filter === 'completed') list = list.filter((t) => t.status === 'completed');

    if (search.trim()) {
      const q = search.toLowerCase();
      list = list.filter((t) => t.title.toLowerCase().includes(q));
    }

    return list.sort((a, b) => {
      if (a.status === 'completed' && b.status !== 'completed') return 1;
      if (a.status !== 'completed' && b.status === 'completed') return -1;
      const order: Record<Priority, number> = { high: 0, medium: 1, low: 2 };
      return order[a.priority] - order[b.priority];
    });
  }, [tasks, filter, search, today]);

  const openCreate = () => { setDetailTask(undefined); setModalVisible(true); };
  const openEdit = (task: Task) => { setDetailTask(task); setModalVisible(true); };
  const openDetail = (task: Task) => { setDetailTask(task); setShowDetail(true); };

  const pendingCount = tasks.filter((t) => t.status !== 'completed').length;
  const completedCount = tasks.filter((t) => t.status === 'completed').length;

  return (
    <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top']}>
      {/* Header */}
      <View style={[styles.header, { borderBottomColor: colors.border }]}>
        <View>
          <Text style={[styles.title, { color: colors.text }]}>Tareas</Text>
          <Text style={[styles.subtitle, { color: colors.textSecondary }]}>
            {pendingCount} pendiente{pendingCount !== 1 ? 's' : ''} · {completedCount} completada{completedCount !== 1 ? 's' : ''}
          </Text>
        </View>
        <TouchableOpacity
          onPress={openCreate}
          style={[styles.addBtn, { backgroundColor: colors.primary }]}
        >
          <Ionicons name="add" size={22} color="#fff" />
        </TouchableOpacity>
      </View>

      {/* Search */}
      <View style={[styles.searchBar, { backgroundColor: colors.surface, borderColor: colors.border }]}>
        <Ionicons name="search-outline" size={16} color={colors.textTertiary} />
        <TextInput
          placeholder="Buscar tareas..."
          placeholderTextColor={colors.textTertiary}
          value={search}
          onChangeText={setSearch}
          style={[styles.searchInput, { color: colors.text }]}
        />
        {search ? (
          <TouchableOpacity onPress={() => setSearch('')}>
            <Ionicons name="close-circle" size={16} color={colors.textTertiary} />
          </TouchableOpacity>
        ) : null}
      </View>

      {/* Filter tabs */}
      <ScrollView
        horizontal
        showsHorizontalScrollIndicator={false}
        contentContainerStyle={styles.filterScroll}
      >
        {(Object.keys(FILTER_LABELS) as FilterTab[]).map((f) => (
          <TouchableOpacity
            key={f}
            onPress={() => setFilter(f)}
            style={[
              styles.filterChip,
              {
                backgroundColor: filter === f ? colors.primary : colors.surface,
                borderColor: filter === f ? colors.primary : colors.border,
              },
            ]}
          >
            <Text
              style={[
                styles.filterLabel,
                { color: filter === f ? '#fff' : colors.textSecondary },
              ]}
            >
              {FILTER_LABELS[f]}
            </Text>
          </TouchableOpacity>
        ))}
      </ScrollView>

      {/* Task list */}
      <ScrollView contentContainerStyle={styles.list} showsVerticalScrollIndicator={false}>
        {filtered.length === 0 ? (
          <EmptyState
            emoji="✅"
            title={search ? 'Sin resultados' : 'Sin tareas aquí'}
            subtitle={search ? `No hay tareas que coincidan con "${search}"` : 'Crea tu primera tarea y empieza a avanzar'}
            action={
              !search ? (
                <Button label="Nueva tarea" onPress={openCreate} size="sm" />
              ) : undefined
            }
          />
        ) : (
          filtered.map((task) => (
            <TaskItem
              key={task.id}
              task={task}
              onComplete={() => completeTask(task.id)}
              onPress={() => openEdit(task)}
            />
          ))
        )}
        <View style={{ height: 80 }} />
      </ScrollView>

      <TaskModal
        visible={modalVisible}
        task={detailTask}
        onClose={() => setModalVisible(false)}
        onSave={(data) => {
          if (detailTask) updateTask(detailTask.id, data);
          else addTask(data);
        }}
        onDelete={deleteTask}
      />
    </SafeAreaView>
  );
}

const styles = StyleSheet.create({
  safe: { flex: 1 },
  header: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'flex-start',
    paddingHorizontal: 20,
    paddingTop: 8,
    paddingBottom: 12,
    borderBottomWidth: 1,
  },
  title: { fontSize: 28, fontWeight: '700', letterSpacing: -0.5 },
  subtitle: { fontSize: 13, marginTop: 2 },
  addBtn: {
    width: 36,
    height: 36,
    borderRadius: 12,
    alignItems: 'center',
    justifyContent: 'center',
    marginTop: 4,
  },
  searchBar: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 8,
    marginHorizontal: 16,
    marginVertical: 10,
    paddingHorizontal: 14,
    paddingVertical: 10,
    borderRadius: 12,
    borderWidth: 1,
  },
  searchInput: { flex: 1, fontSize: 14 },
  filterScroll: {
    paddingHorizontal: 16,
    paddingBottom: 10,
    gap: 8,
  },
  filterChip: {
    paddingHorizontal: 14,
    paddingVertical: 7,
    borderRadius: 20,
    borderWidth: 1,
  },
  filterLabel: { fontSize: 13, fontWeight: '500' },
  list: { paddingHorizontal: 16, gap: 8 },
});
